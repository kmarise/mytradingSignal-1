"""Explicitly armed AQTE automation. Unknown broker outcomes are never retried."""

import asyncio
import copy
import ipaddress
import json
import logging
import math
import os
import re
import sqlite3
import threading
import time
from collections import deque
from collections.abc import Callable, Sequence
from contextlib import closing
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from statistics import fmean
from typing import Any
from uuid import uuid4

import requests
from kiteconnect import KiteConnect

from config import get_settings
from services.aqte_engine import (
    CLOCK_SKEW_SECONDS, Candle, Contract, IST, Policy, SYMBOLS, day, opportunity_key, round_tick, session,
)
from services.aqte_daily_control import IndexControl, SwingSetups, counts, defaults, quality_reason
from services.aqte_engines import ENGINES, EngineConfig, rank_key, veto_reason
from services.aqte_runtime import Latencies
from services.aqte_execution_history import bootstrap_executions, capture_context, save_execution
from services.quantedge_pro import build_candidate
from services.quantedge_hybrid import QuantEdgeHybridOrchestrator
from services.expiryedge_algos import (
    ALGO_KEYS as EXPIRYEDGE_ALGOS, RETIRED_ALGO_KEYS as RETIRED_EXPIRYEDGE_ALGOS,
    ALGO_NAMES as EXPIRYEDGE_NAMES, ALGOS as EXPIRYEDGE_CATALOG,
    PER_ALGO_MAX_TRADES as EXPIRYEDGE_PER_ALGO_TRADES, TARGET_R as EXPIRYEDGE_TARGET_R,
    TRAIL_START_R as EXPIRYEDGE_TRAIL_START_R, ExpiryEdgeDesk, idle_result as expiryedge_idle,
    setup_key as expiryedge_setup_key,
)
from services.expiryedge import get_config as get_expiryedge_config
from services.expiryedge_ai import evaluate_opening_range
from services.quantumedge_intraday import DAILY_LOSS_LIMIT as QUANTUMEDGE_DAILY_LOSS_LIMIT, QuantumEdgeIntradayService
from services.quantumedge_institutional import InstitutionalDecisionEngine

logger = logging.getLogger(__name__)
TERMINAL = {"COMPLETE", "CANCELLED", "REJECTED"}
KILL_TAG = "AQTEKILL"
# Every AQTE order carries its 16-hex trade id + E (entry) / S (stop); manual Kite orders never do.
AQTE_TAG = re.compile(r"[0-9a-f]{16}[ES]")
QUANTEDGE_TAG = re.compile(r"QEP[0-9a-f]{13}[ES]")
QUANTUMEDGE_TAG = re.compile(r"QEI[0-9a-f]{13}[ES]")
EXPIRYEDGE_TAG = re.compile(r"XEA[0-9a-f]{13}[ES]")
EXPIRYEDGE_AI_TAG = re.compile(r"EAI[0-9a-f]{13}[ES]")
KILL_EXCHANGES = {"NFO", "BFO", "NSE", "BSE"}
KILL_MAX_REJECTS = 5
KILL_SETTLE_SECONDS = 4
# Marketable limit: fills at the best available price, bounded to stay inside exchange price bands.
KILL_SLIPPAGE = 0.05
# A standing ON request retries preflight/arming at most once per minute while it waits.
ACTIVATION_RETRY_SECONDS = 60
# A skipped automated entry (price moved, quote stale) is re-evaluated after this many seconds.
ENTRY_RETRY_SECONDS = 5
ENTRY_SCAN_AUDIT_SECONDS = 60
DAILY_CONTROL_DEFAULTS_VERSION = 1
AUTOMATION_APPROVAL_VERSION = 1
SMART_AI_CONFIRMATION_MAX_AGE_SECONDS = 30
ENTRY_CUTOFF_MINUTE = 15 * 60 + 15
MARKET_WAIT = "Market data and pre-open analysis start at 09:00 IST; live auto-trading arms on weekdays from 09:15 to 15:15 IST"
# Kite rejects more than 25 modifications per order; trailing must leave headroom for the exit.
KITE_MAX_MODIFICATIONS = 25
EXIT_MODIFY_RESERVE = 5
OWNER_LABELS = {
    "QUANTEDGE": "QuantEdge Pro", "QUANTUMEDGE": "QuantumEdge IntraDay Algo", "EXPIRYEDGE": "6 Algo Desk",
    "EXPIRYEDGE_AI": "ExpiryEdge AI Algo",
}
OWNER_SOURCES = {
    "QUANTEDGE": "quantedge_live", "QUANTUMEDGE": "quantumedge_intraday", "EXPIRYEDGE": "expiryedge_live",
    "EXPIRYEDGE_AI": "expiryedge_ai_live",
}
# Owners with their own desks; AQTE's controller views exclude their trades and proposals.
SEPARATE_OWNERS = ("QUANTEDGE", "QUANTUMEDGE", "EXPIRYEDGE", "EXPIRYEDGE_AI")
EXPIRYEDGE_SCAN_SECONDS = 1.0
EXPIRYEDGE_AI_RISK_CAP = 3000.0
EXPIRYEDGE_AI_DAILY_LOSS_CAP = 3000.0
EXPIRYEDGE_AI_MAX_TRADES = 1
EXPIRYEDGE_AI_STOP_FRACTION = 0.20
EXPIRYEDGE_AI_TRAIL_GAP_R = 0.5
# Unexpected (non-guard) scan failures in a row before every 6 Algo Desk algo fails safe to OFF.
EXPIRYEDGE_MAX_FAILURES = 3


class LiveBlocked(ValueError):
    pass


class EntrySkipped(LiveBlocked):
    """Transient market condition: skip this entry attempt without disarming automation."""


def entry_window(at):
    dt = datetime.fromtimestamp(at, IST)
    if not session(at) or dt.hour * 60 + dt.minute >= ENTRY_CUTOFF_MINUTE:
        return False
    try:
        from services.market_session_controller import NSE_HOLIDAYS
        return dt.strftime("%Y-%m-%d") not in NSE_HOLIDAYS
    except ImportError:
        return False


def aqte_order(order):
    tag = str(order.get("tag") or "")
    return tag == KILL_TAG or AQTE_TAG.fullmatch(tag) is not None


def algo_order(order):
    tag = str(order.get("tag") or "")
    return (
        aqte_order(order) or QUANTEDGE_TAG.fullmatch(tag) is not None
        or QUANTUMEDGE_TAG.fullmatch(tag) is not None
        or EXPIRYEDGE_TAG.fullmatch(tag) is not None
        or EXPIRYEDGE_AI_TAG.fullmatch(tag) is not None
    )


def performance(trades):
    """Broker-reconciled net P&L statistics; empty history reports None instead of invented ratios."""
    pnls = [trade["net_pnl"] for trade in sorted(trades, key=lambda trade: trade.get("exit_at") or trade["entry_at"])]
    wins = [pnl for pnl in pnls if pnl > 0]
    losses = [pnl for pnl in pnls if pnl < 0]
    equity = peak = drawdown = 0.0
    for pnl in pnls:
        equity += pnl
        peak = max(peak, equity)
        drawdown = max(drawdown, peak - equity)
    gross_loss = -sum(losses)
    return dict(
        trades=len(pnls), wins=len(wins), losses=len(losses),
        win_rate=round(100 * len(wins) / len(pnls), 1) if pnls else None,
        net_pnl=round(sum(pnls), 2),
        profit_factor=round(sum(wins) / gross_loss, 2) if gross_loss > 0 else None,
        max_drawdown=round(drawdown, 2),
        avg_win=round(fmean(wins), 2) if wins else None,
        avg_loss=round(fmean(losses), 2) if losses else None,
        expectancy=round(fmean(pnls), 2) if pnls else None,
    )


def kill_price(ltp, side):
    steps = ltp * (1 - KILL_SLIPPAGE if side == "SELL" else 1 + KILL_SLIPPAGE) / 0.05
    steps = math.floor(steps + 1e-9) if side == "SELL" else math.ceil(steps - 1e-9)
    return round(max(1, steps) * 0.05, 2)


def outbound_ip():
    """Public-IP service receives no account data, keys, tokens or order payloads."""
    with requests.Session() as client:
        client.trust_env = False
        response = client.get("https://api.ipify.org", timeout=5)
        response.raise_for_status()
        return str(ipaddress.IPv4Address(response.text.strip()))


def broker_client():
    settings = get_settings()
    if not settings.zerodha_api_key or not settings.zerodha_access_token:
        raise LiveBlocked("Existing Kite access token is missing; sign in using the existing login")
    client = KiteConnect(api_key=settings.zerodha_api_key, timeout=5)
    client.set_access_token(settings.zerodha_access_token)
    return client


def strategy_lab_confirmation_reason(result, decision, now=None):
    if not isinstance(result, dict):
        return "AQTE 5-minute strategy confirmation is unavailable"
    if result.get("data_status") != "LIVE":
        return "AQTE confirmation market data is not live"
    tick_age = result.get("tick_age_seconds")
    if (type(tick_age) not in (int, float) or not math.isfinite(tick_age)
            or tick_age < 0 or tick_age > 10):
        return "AQTE confirmation market data is stale"

    lab = result.get("strategy_lab")
    if not isinstance(lab, dict):
        return "AQTE 5-minute Strategy Lab data is unavailable"
    updated = lab.get("updated")
    if type(updated) not in (int, float) or not math.isfinite(updated):
        return "AQTE 5-minute Strategy Lab timestamp is unavailable"
    age = (time.time() if now is None else now) - updated / 1000
    if age < 0 or age > SMART_AI_CONFIRMATION_MAX_AGE_SECONDS:
        return "AQTE 5-minute Strategy Lab data is stale"

    consensus = lab.get("consensus")
    if not isinstance(consensus, dict) or consensus.get("fired") is not True:
        return "AQTE 5-minute consensus is not fired"
    expected = {"BUY CE": "BUY_CE", "BUY PE": "BUY_PE"}.get(decision)
    if expected is None:
        return "AQTE entry direction is unavailable for Smart AI confirmation"
    actual = consensus.get("signal")
    if actual != expected:
        return f"AQTE 5-minute consensus {actual or 'NEUTRAL'} does not confirm {decision}"
    return None


def aqte_confirmation_reason(symbol, decision):
    try:
        from services.aqte_confirmation_service import get_aqte_confirmation_service

        result = get_aqte_confirmation_service().get_result(symbol)
    except ImportError:
        logger.exception("AQTE could not import its 5-minute confirmation service for %s", symbol)
        return "AQTE 5-minute strategy confirmation is unavailable"
    return strategy_lab_confirmation_reason(result, decision)


class AQTELiveService:
    def __init__(self, path=None, market=None, settings=None, broker=None, ip_check=None):
        self.path = Path(path or Path(__file__).resolve().parent.parent / "data" / "aqte" / "live.sqlite3")
        self.market = market
        self.settings = settings or get_settings
        self.broker = broker or broker_client
        self.ip_check = ip_check or outbound_ip
        self.lock = threading.RLock()
        self.state = {"armed_day": None, "automation_on": False, "automation_wanted": False, "killed": False,
                      "account": None, "active": None, "quantumedge_positions": [],
                      "trades": [], "used": [], "daily_controls": defaults(),
                      "daily_entries": [], "daily_controls_version": DAILY_CONTROL_DEFAULTS_VERSION,
                      "automation_approval_version": AUTOMATION_APPROVAL_VERSION,
                      "quantedge": {"enabled": False, "lots": 1},
                      "quantumedge": {
                          "enabled": False,
                          "daily_loss_limit": 5000,
                          "limits_defaults_version": 1,
                          "indices": {
                              symbol: {"enabled": True, "lots": 1, "risk_per_lot": 2000}
                              for symbol in SYMBOLS
                          },
                      },
                      "expiryedge": {"algos": {key: False for key in EXPIRYEDGE_ALGOS}},
                      "expiryedge_ai": {"enabled": False, "error": None}}
        self.expiryedge = ExpiryEdgeDesk()
        self.expiryedge_waiting = None
        self.expiryedge_error = None
        self.expiryedge_failures = 0
        self.expiryedge_hold_until = 0.0
        self.expiryedge_skip_until = {}
        self.expiryedge_scanned_at = 0.0
        self.expiryedge_ai_scanned_at = 0.0
        self.expiryedge_ai_failures = 0
        self.expiryedge_ai_next_activation = 0.0
        self.quantedge_next_activation = 0.0
        self.quantumedge_next_activation = 0.0
        self.quantedge_hybrid = QuantEdgeHybridOrchestrator()
        self.quantumedge = QuantumEdgeIntradayService()
        self.quantumedge_institutional = InstitutionalDecisionEngine()
        self.quantumedge_entry_blocks: dict[str, tuple[str, str]] = {}
        self.proposals = {}
        self.check = None
        self.error = None
        self.waiting = None
        self.entry_note = None
        self.skip_until = {}
        self.skip_reasons = {}
        self.entry_scan = None
        self.next_scan_audit = 0.0
        self.next_activation = 0.0
        self.ready = False
        self.task = None
        self.stop_event = asyncio.Event()
        self.owner_file = None
        self.kill_sent = {}
        self.kill_seen = set()
        self.metrics = Latencies()
        self.loop = None
        self.wake_event = asyncio.Event()
        self.order_dirty = threading.Event()
        self.update_lock = threading.Lock()
        self.broker_updates = deque(maxlen=50)
        self.opportunities = {}
        self.prepared_day = None
        self.prepare_after = 0.0
        self.prepare_error = None

    def acquire_owner(self):
        self.owner_file = open(str(self.path) + ".lock", "a+b")
        try:
            if os.name == "nt":
                import msvcrt
                self.owner_file.write(b"0")
                self.owner_file.flush()
                self.owner_file.seek(0)
                msvcrt.locking(self.owner_file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.owner_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self.owner_file.close()
            self.owner_file = None
            raise LiveBlocked("Another AQTE live process owns this journal; use a single backend worker") from exc

    def release_owner(self):
        if self.owner_file:
            self.owner_file.close()
            self.owner_file = None

    def initialize(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.acquire_owner()
        with closing(sqlite3.connect(str(self.path), timeout=10)) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            history_exists = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='live_executions'").fetchone() is not None
            db.executescript("""
                CREATE TABLE IF NOT EXISTS live_state (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS live_audit (
                    id INTEGER PRIMARY KEY, at REAL NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS live_opportunities (
                    opportunity_key TEXT PRIMARY KEY, at REAL NOT NULL, payload TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS live_opportunity_time ON live_opportunities(at);
                CREATE TABLE IF NOT EXISTS live_executions (
                    id TEXT PRIMARY KEY, at REAL NOT NULL, payload TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS live_execution_time ON live_executions(at,id);
            """)
            row = db.execute("SELECT payload FROM live_state WHERE id=1").fetchone()
            if row:
                self.state = json.loads(row[0])
            bootstrap_executions(db, self.state, force=not history_exists)
            self.opportunities = {key: json.loads(payload) for key, payload in reversed(db.execute(
                "SELECT opportunity_key,payload FROM live_opportunities ORDER BY at DESC LIMIT 512").fetchall())}
        self.state["armed_day"] = None
        self.state["automation_on"] = False
        self.state.setdefault("quantumedge_positions", [])
        extra_positions = self.state["quantumedge_positions"]
        active = self.state.get("active")
        if (not isinstance(extra_positions, list) or any(
            not isinstance(position, dict) or position.get("owner") != "QUANTUMEDGE"
            for position in extra_positions
        )):
            raise LiveBlocked("Invalid saved QuantumEdge positions; journal requires repair before trading")
        if active is None and extra_positions:
            self.state["active"] = extra_positions.pop(0)
            active = self.state["active"]
        if (active and active.get("owner") != "QUANTUMEDGE" and extra_positions) or (
            len(extra_positions) + (1 if active and active.get("owner") == "QUANTUMEDGE" else 0) > len(SYMBOLS)
        ):
            raise LiveBlocked("Inconsistent saved QuantumEdge positions; journal requires repair before trading")
        quantumedge_positions = ([active] if active and active.get("owner") == "QUANTUMEDGE" else []) + extra_positions
        if (len({position.get("symbol") for position in quantumedge_positions}) != len(quantumedge_positions)
                or len({position.get("id") for position in quantumedge_positions}) != len(quantumedge_positions)):
            raise LiveBlocked("Duplicate saved QuantumEdge positions; journal requires repair before trading")
        self.state.setdefault("daily_controls", defaults())
        self.state.setdefault("daily_entries", [])
        self.state.setdefault("quantedge", {"enabled": False, "lots": 1})
        if (not isinstance(self.state["quantedge"], dict) or
                type(self.state["quantedge"].get("enabled")) is not bool or
                type(self.state["quantedge"].get("lots")) is not int or
                not 1 <= self.state["quantedge"]["lots"] <= 5):
            raise LiveBlocked("Invalid QuantEdge Pro configuration; journal requires repair before trading")
        self.state["quantedge"]["enabled"] = False
        quantumedge = self.state.setdefault("quantumedge", {
            "enabled": False,
            "daily_loss_limit": 5000,
            "limits_defaults_version": 1,
            "indices": {symbol: {"enabled": True, "lots": 1, "risk_per_lot": 2000}
                        for symbol in SYMBOLS},
        })
        quantumedge.setdefault("daily_loss_limit", 5000)
        if quantumedge.setdefault("limits_defaults_version", 0) < 1:
            if quantumedge["daily_loss_limit"] == QUANTUMEDGE_DAILY_LOSS_LIMIT:
                quantumedge["daily_loss_limit"] = 5000
            for index in quantumedge.get("indices", {}).values():
                if isinstance(index, dict) and index.get("risk_per_lot") == 500:
                    index["risk_per_lot"] = 2000
            quantumedge["limits_defaults_version"] = 1
        if (isinstance(quantumedge["daily_loss_limit"], bool)
                or not isinstance(quantumedge["daily_loss_limit"], (int, float))
                or not math.isfinite(quantumedge["daily_loss_limit"])
                or not 0 < quantumedge["daily_loss_limit"] <= 10_000_000):
            raise LiveBlocked("Invalid QuantumEdge IntraDay daily loss limit; journal requires repair")
        quantumedge.setdefault("indices", {})
        for symbol in SYMBOLS:
            quantumedge["indices"].setdefault(
                symbol, {"enabled": True, "lots": 1, "risk_per_lot": 2000})
        quantumedge["enabled"] = False
        if any(
            not isinstance(quantumedge["indices"].get(symbol), dict)
            or type(quantumedge["indices"][symbol].get("enabled")) is not bool
            or type(quantumedge["indices"][symbol].get("lots")) is not int
            or not 1 <= quantumedge["indices"][symbol]["lots"] <= 5
            or isinstance(quantumedge["indices"][symbol].get("risk_per_lot"), bool)
            or not isinstance(quantumedge["indices"][symbol].get("risk_per_lot"), (int, float))
            or not math.isfinite(quantumedge["indices"][symbol]["risk_per_lot"])
            or not 0 < quantumedge["indices"][symbol]["risk_per_lot"] <= 10_000_000
            for symbol in SYMBOLS
        ):
            raise LiveBlocked("Invalid QuantumEdge IntraDay index configuration; journal requires repair")
        expiryedge = self.state.setdefault("expiryedge", {"algos": {key: False for key in EXPIRYEDGE_ALGOS}})
        algos = expiryedge.get("algos") if isinstance(expiryedge, dict) else None
        if (not isinstance(algos, dict) or
                not set(algos) <= set(EXPIRYEDGE_ALGOS) | RETIRED_EXPIRYEDGE_ALGOS or
                any(type(value) is not bool for value in algos.values())):
            raise LiveBlocked("Invalid 6 Algo Desk configuration; journal requires repair before trading")
        # Every live-entry approval requires a fresh manual ON after backend startup.
        expiryedge["algos"] = {key: False for key in EXPIRYEDGE_ALGOS}
        expiryedge_ai = self.state.setdefault("expiryedge_ai", {"enabled": False, "error": None})
        if (not isinstance(expiryedge_ai, dict) or type(expiryedge_ai.get("enabled")) is not bool or
                (expiryedge_ai.get("error") is not None and not isinstance(expiryedge_ai["error"], str))):
            raise LiveBlocked("Invalid standalone ExpiryEdge AI configuration; journal requires repair before trading")
        expiryedge_ai["enabled"] = False
        self.state.setdefault("flatten_pending", False)
        self.state["automation_wanted"] = False
        if set(self.state["daily_controls"]) != set(SYMBOLS):
            raise LiveBlocked("Invalid saved daily-control index set; journal requires repair before trading")
        version = self.state.get("daily_controls_version", 0)
        if version not in (0, DAILY_CONTROL_DEFAULTS_VERSION):
            raise LiveBlocked("Unsupported daily-control defaults version; journal requires repair before trading")
        migrated = version == 0
        controls = {}
        for symbol, control in self.state["daily_controls"].items():
            score = control.get("min_confidence", 75)
            if migrated and type(score) is int and 90 <= score <= 100:
                score = 75
            restored = IndexControl(**{**control, "min_confidence": score})
            if migrated:
                restored.enabled = True
                restored.style = "both"
                restored.setups = SwingSetups()
            controls[symbol] = restored.model_dump()
        self.state["daily_controls"] = controls
        self.state["daily_controls_version"] = DAILY_CONTROL_DEFAULTS_VERSION
        if migrated:
            # Broader entry permissions require a fresh owner approval, never a standing ON request.
            self.state["automation_wanted"] = False
            logger.warning("AQTE controls migrated: all indices/styles/setups selected, score floor 75-80; "
                           "Auto Trade is OFF pending fresh approval")
        approval_version = self.state.get("automation_approval_version", 0)
        if type(approval_version) is not int or approval_version not in (0, AUTOMATION_APPROVAL_VERSION):
            raise LiveBlocked("Unsupported automation approval version; journal requires repair before trading")
        approval_migrated = approval_version == 0
        self.state["automation_approval_version"] = AUTOMATION_APPROVAL_VERSION
        if approval_migrated:
            # Removing an entry gate must not activate a previously saved ON request.
            self.state["automation_wanted"] = False
            logger.warning("AQTE paper-approval gate removed; Auto Trade is OFF pending fresh approval")
        activated = []
        if (self.quantumedge.smart_trailing_stop_enabled() and
                os.getenv("QUANTUMEDGE_SMART_TRAILING_EXISTING", "false").strip().lower() in
                {"1", "true", "yes", "on"}):
            for position in quantumedge_positions:
                if not position.get("trailing_mode"):
                    position["trailing_mode"] = "SMART_ATR_STRUCTURE"
                    position["trailing_status"] = "ACTIVATION_PENDING"
                    activated.append(position["id"])
        self.save("RESTART_DISARMED", automation_wanted=self.state["automation_wanted"],
                  daily_controls_migrated=migrated, automation_approval_migrated=approval_migrated,
                  smart_trailing_activated=activated)
        self.ready = True

    def _publish_live_event(self, kind, payload, execution):
        from services.engine_events import get_engine_event_service

        execution = execution or payload.get("execution") or payload.get("trade") or self.state.get("active") or {}
        opportunity = payload.get("record") or {}
        owner = (execution.get("owner") or (payload.get("proposal") or {}).get("owner") or
                 opportunity.get("owner") or "AQTE")
        label = OWNER_LABELS.get(owner, "AQTE")
        trade_key = ((execution or {}).get("id") or payload.get("order_id") or
                     (payload.get("record") or {}).get("key") or "controller")
        instrument = ((execution or {}).get("contract") or {}).get("trading_symbol")

        def publish(event_type, message, severity="info", suffix="", instrument_override=None):
            get_engine_event_service().publish_threadsafe(
                event_type, message, instrument=instrument_override or instrument or (execution or {}).get("symbol"),
                severity=severity, source=OWNER_SOURCES.get(owner, "aqte_live"),
                idempotency_key=f"{owner.lower()}-live:{trade_key}:{kind}:{suffix or kind}",
            )

        if kind == "OPPORTUNITY":
            record = payload.get("record") or {}
            state = record.get("state")
            event_type = {
                "REJECTED": "SIGNAL_REJECTED",
                "MISSED": "OPPORTUNITY_MISSED",
                "EXPIRED": "OPPORTUNITY_EXPIRED",
                "ACCEPTED": "OPPORTUNITY_ACCEPTED",
            }.get(state)
            if event_type:
                reason = record.get("reason")
                label = OWNER_LABELS.get(record.get("owner")) or record.get("symbol", "AQTE")
                message = f"{label} {record.get('style', 'trade')} opportunity {str(state).lower()}"
                if reason:
                    message += f": {reason}"
                publish(event_type, message, "warning" if state in ("REJECTED", "MISSED") else "info",
                        f"{state}:{int(record.get('at', time.time()) * 1000)}", record.get("symbol"))
                if state == "REJECTED" and isinstance(reason, str) and (
                    "daily" in reason.lower() or "loss limit" in reason.lower()
                ):
                    publish("DAILY_RISK_LIMIT_TRIGGERED", f"{label} risk gate: {reason}", "warning",
                            f"risk:{int(record.get('at', time.time()) * 1000)}", record.get("symbol"))
        elif kind == "ENTRY_INTENT":
            publish("RISK_VALIDATION_PASSED", f"{label} entry passed controller risk validation", "success", "risk")
            publish("TRADE_EXECUTION_INITIATED", f"{label} initiated the broker order-submission workflow", "info", "intent")
        elif kind == "ENTRY_ACK":
            publish("ZERODHA_ORDER_SUBMITTED", f"{label} entry order submitted to Zerodha", "info")
        elif kind == "ENTRY_UNCERTAIN":
            publish("ORDER_STATUS_UNCERTAIN", "Entry submission outcome is uncertain; broker reconciliation is required",
                    "warning")
        elif kind == "ENTRY_UNFILLED":
            publish("ORDER_UNFILLED", f"{label} entry order was not filled", "warning")
        elif kind == "ENTRY_CANCEL_ACK":
            publish("ORDER_CANCEL_REQUESTED", f"{label} requested entry-order cancellation", "warning")
        elif kind == "PROTECTION_ACK":
            publish("STOP_LOSS_SUBMITTED", f"{label} protective stop order submitted to Zerodha", "info")
        elif kind == "TRAIL_ACK":
            publish("TRAILING_STOP_ADJUSTMENT_SUBMITTED", f"{label} submitted a trailing stop adjustment", "info",
                    f"stop:{execution.get('stop')}:{execution.get('trail_at')}")
        elif kind == "TRAIL_CONFIRMED":
            stop = payload.get("stop")
            message = f"{label} trailing stop-loss confirmed"
            if isinstance(stop, (int, float)) and math.isfinite(stop):
                message += f" at {stop:.2f}"
            publish("TRAILING_STOP_UPDATED", message, "success", f"stop:{stop}")
        elif kind == "EXIT_REPRICE_ACK":
            publish("POSITION_EXIT_INITIATED", f"{label} submitted a protective exit-order update", "warning")
        elif kind == "LIVE_CLOSED":
            trade = payload.get("trade") or {}
            reason = trade.get("exit_reason") or "broker-reconciled exit"
            if reason == "TARGET":
                publish("TARGET_REACHED", f"{label} target exit was broker-reconciled", "success", "target")
            publish("POSITION_EXITED", f"{label} position exited: {reason}", "success", f"exit:{reason}")
        elif kind == "PREPARATION_BLOCKED":
            publish("PREMARKET_PREPARATION_BLOCKED", "AQTE broker preparation was blocked", "warning")
        elif kind in ("AUTOMATION_FAULT_STOPPED", "KILL_SWITCH"):
            publish("AUTOMATION_STOPPED", f"{label} automation stopped by a safety control", "error")
        elif kind == "QUANTEDGE_SCAN_BLOCKED":
            publish("ENGINE_ERROR", "QuantEdge Pro scan was disarmed; inspect its status for the exact reason", "error")
        elif kind == "EXPIRYEDGE_SCAN_BLOCKED":
            publish("ENGINE_ERROR", "6 Algo Desk algos were switched OFF; inspect the desk for the exact reason",
                    "error")

    def save(self, kind, **payload):
        try:
            with closing(sqlite3.connect(str(self.path), timeout=10)) as db, db:
                db.execute("INSERT INTO live_state VALUES(1,?) ON CONFLICT(id) DO UPDATE SET payload=excluded.payload",
                           (json.dumps(self.state, allow_nan=False),))
                db.execute("INSERT INTO live_audit(at,kind,payload) VALUES(?,?,?)",
                           (time.time(), kind, json.dumps(payload, allow_nan=False)))
                execution = payload.get("execution") or payload.get("trade") or self.state.get("active")
                if execution:
                    save_execution(db, execution, time.time())
                if kind == "OPPORTUNITY":
                    record = payload["record"]
                    db.execute("INSERT INTO live_opportunities VALUES(?,?,?) ON CONFLICT(opportunity_key) "
                               "DO UPDATE SET at=excluded.at,payload=excluded.payload",
                               (record["key"], record["at"], json.dumps(record, allow_nan=False)))
        except (sqlite3.Error, OSError, ValueError):
            self.ready = False
            self.state["armed_day"] = None
            self.state["automation_on"] = False
            self.state["automation_wanted"] = False
            self.state["quantedge"]["enabled"] = False
            self.state["quantumedge"]["enabled"] = False
            self.state["expiryedge_ai"]["enabled"] = False
            self.expiryedge_off()
            logger.exception("AQTE live journal failed; broker mutations blocked")
            raise
        self._publish_live_event(kind, payload, execution)
        morning = self.morning_service()
        if morning is not None:
            active = self.state.get("active")
            morning.active_token = active["contract"]["token"] if active and str(
                active.get("strategy", "")).startswith("morning_") else None
        if morning is not None and kind == "OPPORTUNITY" and payload["record"].get("style") == "morning":
            morning.audit("OPPORTUNITY", payload["record"], payload["record"]["symbol"])
        if morning is not None and execution and str(execution.get("strategy", "")).startswith("morning_"):
            from services.aqte_execution_history import execution_record
            morning.audit("EXECUTION_" + kind, execution_record(execution, time.time()), execution.get("symbol"))

    def status(self):
        with self.lock:
            cfg = self.settings()
            now = time.time()
            active_record = self.state["active"]
            active = (copy.deepcopy(active_record) if not active_record or
                      active_record.get("owner") not in SEPARATE_OWNERS else None)
            if active:
                market = self.service()
                with market.lock:
                    quantity = max(0, active["filled"] - active.get("exited", 0))
                    order = {
                        **active, "token": active["contract"]["token"], "quantity": quantity,
                        "entry_cost": self.costs(active["entry_price"], active["filled"]) *
                            quantity / active["filled"] if active["filled"] else 0,
                    }
                    active["metrics"] = market.engine.position_metrics(
                        order, now, healthy=market.started and not market.failed.is_set())
            trades = [trade for trade in self.state["trades"] if trade.get("owner") not in SEPARATE_OWNERS]
            visible_trades = [trade for trade in trades[:-20] if day(trade["exit_at"]) == day(now)] + trades[-20:]
            automation_on = bool(self.state.get("automation_on")) and \
                self.state["armed_day"] == day(now) and not self.state["killed"]
            wanted = bool(self.state.get("automation_wanted")) and not self.state["killed"]
            snapshot = self.service().snapshot()
            selections = {symbol: self.select_entry(symbol, signal)
                          for symbol, signal in snapshot["data"].items()}
            return {
                "generated_at": now, "daily_counts": counts(self.state, now),
                "enabled": cfg.aqte_live_enabled,
                "unvalidated_rules": cfg.aqte_live_allow_unvalidated_rules,
                "expected_ip": cfg.aqte_live_static_ip, "preflight": copy.deepcopy(self.check),
                "armed": self.state["armed_day"] == day(now) and not self.state["killed"],
                "automation_on": automation_on, "automation_wanted": wanted,
                "automation_waiting": self.waiting_reason(now) if wanted and not automation_on else None,
                "entry_window": entry_window(now),
                "killed": self.state["killed"], "flatten_pending": bool(self.state.get("flatten_pending")),
                "active": active, "error": self.error, "entry_note": self.entry_note,
                "entry_scan": copy.deepcopy(self.entry_scan),
                "styles": {symbol: selected["style"] for symbol, selected in selections.items()},
                "style_checks": {symbol: selected["style_checks"] for symbol, selected in selections.items()},
                "trail_starts": {symbol: control["trail_start_r"]
                                 for symbol, control in self.state["daily_controls"].items()},
                # Lets the UI mirror enabled_setup() and show the setup the controller would actually trade.
                "swing_setups": {symbol: dict(control["setups"])
                                 for symbol, control in self.state["daily_controls"].items()
                                 if isinstance(control.get("setups"), dict)},
                "entry_blocks": {symbol: selected["check"][0] for symbol, selected in selections.items()},
                "entry_plans": {symbol: selected["check"][1] for symbol, selected in selections.items()},
                "ranking": sorted(snapshot["data"], key=lambda symbol: rank_key(
                    selections[symbol]["signal"]), reverse=True),
                "ready": self.ready, "trades": copy.deepcopy(visible_trades),
                "morning": {**self.morning_service().snapshot(),
                            "enabled": self.state.get("morning_enabled") is True}
                           if self.morning_service() is not None else None,
                "limits": {"risk_per_trade": cfg.aqte_live_risk_per_trade,
                           "daily_loss": cfg.aqte_live_daily_loss, "max_trades": cfg.aqte_live_max_trades,
                           "max_losses": cfg.aqte_live_max_losses, "max_lots": 1},
            }

    def pins(self):
        with self.lock:
            return {
                trade["contract"]["token"]: Contract(**trade["contract"])
                for trade in self.active_trades()
            }

    def active_trades(self):
        active = self.state.get("active")
        return ([active] if active else []) + list(self.state.get("quantumedge_positions", ()))

    def quantumedge_positions(self):
        active = self.state.get("active")
        return ([active] if active and active.get("owner") == "QUANTUMEDGE" else []) + list(
            self.state.get("quantumedge_positions", ()))

    def find_active_trade(self, trade_id):
        return next((trade for trade in self.active_trades() if trade.get("id") == trade_id), None)

    def quantumedge_slot_reason(self, symbol):
        active = self.state.get("active")
        if active and active.get("owner") != "QUANTUMEDGE":
            return "The shared execution manager is occupied by another strategy"
        positions = self.quantumedge_positions()
        if any(position["symbol"] == symbol for position in positions):
            return f"QuantumEdge already has an active {symbol} position"
        if len(positions) >= len(SYMBOLS):
            return "All three QuantumEdge index slots are occupied"
        return None

    def effective(self, symbol, signal):
        return self.select_entry(symbol, signal)["signal"]

    def select_entry(self, symbol, signal):
        """Pick one allowed, risk-cleared style before ranking; this never calls the broker."""
        control = self.state["daily_controls"][symbol]
        allowed = control.get("style", "swing")
        scalp = signal.get("scalp") or {}
        candidates = []
        if allowed in ("scalp", "both"):
            candidates.append(("scalp", {
                **signal, "decision": scalp.get("decision") or "WAIT", "strategy": scalp.get("strategy"),
                "confidence": scalp.get("confidence"), "contract": scalp.get("contract"),
                "entry": scalp.get("entry"), "reasons": scalp.get("reasons") or ["Waiting for a quick-scalp setup"]}))
        if allowed in ("swing", "both"):
            candidates.append(("swing", self.enabled_setup(control, signal)))
        if self.state.get("morning_enabled") is True and isinstance(signal.get("morning"), dict):
            morning = signal["morning"]
            candidates.append(("morning", {**morning, "engines": signal.get("engines") or [],
                                           "orchestration": signal.get("orchestration")}))
        if not candidates:
            waiting = {**signal, "decision": "WAIT", "strategy": None, "confidence": None,
                       "contract": None, "entry": None, "reasons": ["No entry style selected in Controls"]}
            return dict(style=None, signal=waiting, check=self.entry_check(symbol, waiting), style_checks={})
        evaluated = [dict(style=style, signal=candidate, check=self.entry_check(symbol, candidate))
                     for style, candidate in candidates]
        selected = max(evaluated, key=lambda candidate: (
            candidate["check"][0] is None, *rank_key(candidate["signal"])))
        return {**selected, "style_checks": {item["style"]: item["check"][0] for item in evaluated}}

    @staticmethod
    def enabled_setup(control, signal):
        """When the engine's best swing setup is OFF, use the best ON same-side setup that passed its own gate.

        Same side means the same option contract and entry price; quality_reason still re-derives the gate.
        """
        enabled = control.get("setups") or {}
        if signal.get("decision") not in ("BUY CE", "BUY PE") or enabled.get(signal.get("strategy")):
            return signal
        side = signal["decision"][-2:]
        for setup in signal.get("setups") or ():
            if setup.get("passed") is True and setup.get("side") == side and enabled.get(setup.get("name")):
                return {**signal, "strategy": setup["name"], "confidence": setup["score"],
                        "reasons": [setup["name"].replace("_", " "), *(signal.get("reasons") or [])[1:]]}
        return signal

    @staticmethod
    def setup_key(symbol, signal):
        # One entry per strategy candle; scalp tier changes inside the candle are the same setup.
        if signal.get("source") == "morning":
            return f'{symbol}:morning:{signal["intelligence"]["at"]}:{signal["decision"][-2:]}'
        return opportunity_key(symbol, signal)

    def control_reason(self, symbol, signal):
        control = self.state["daily_controls"][symbol]
        if not control["enabled"]:
            return "Index auto trading disabled"
        count = counts(self.state, time.time(), symbol)
        if count["executed"] + count["reserved"] >= control["max_trades"]:
            return "Daily index trade limit reached"
        total = counts(self.state, time.time())
        if total["executed"] + total["reserved"] >= self.settings().aqte_live_max_trades:
            return "Account-wide daily trade cap reached"
        pnl = sum(t["net_pnl"] for t in self.state["trades"]
                  if t["symbol"] == symbol and day(t["entry_at"]) == day(time.time()))
        if pnl <= -min(control["daily_loss"], self.settings().aqte_live_daily_loss):
            return "Daily index loss limit reached"
        for entry in self.state["daily_entries"]:
            if entry["symbol"] == symbol and day(entry["at"]) == day(time.time()) and (
                entry.get("filled") or entry.get("pending")
            ) and entry.get("token") == (signal.get("contract") or {}).get("token"):
                price = (signal.get("entry") or {}).get("maximum")
                if price and (time.time() - entry["at"] < 300 or abs(price - entry["price"]) / entry["price"] < 0.01):
                    return "Duplicate/near-identical contract entry blocked"
        if signal.get("decision") not in ("BUY CE", "BUY PE") or not signal.get("entry"):
            return "; ".join(signal.get("reasons") or ["No confirmed LONG CE/PE opportunity"])
        if signal.get("source") == "morning":
            morning = self.morning_service()
            if self.state.get("morning_enabled") is not True or morning is None:
                return "Separate owner approval for Morning Trade Engine is OFF"
            reason = morning.quality_reason(symbol, signal, control["min_confidence"],
                                            self.settings().aqte_live_allow_unvalidated_rules)
        else:
            reason = quality_reason(signal, control, self.settings().aqte_live_allow_unvalidated_rules)
        if reason:
            return reason
        # The 12 engines never approve an entry; they can only block one they clearly oppose.
        config = getattr(self.service(), "engine_config", None)
        reason = veto_reason(signal, config if isinstance(config, EngineConfig) else EngineConfig())
        if reason:
            return reason
        if signal.get("source") != "morning":
            return aqte_confirmation_reason(symbol, signal["decision"])
        return None

    def morning_service(self):
        from services.aqte_morning import MorningService
        service = getattr(self.service(), "morning", None)
        return service if isinstance(service, MorningService) else None

    def set_morning(self, enabled):
        with self.lock:
            if not self.ready:
                raise LiveBlocked("Live journal unavailable; morning approval was not saved")
            morning = self.morning_service()
            if enabled:
                self.config_guard()
                if self.state["killed"]:
                    raise LiveBlocked("Emergency stop is latched; morning approval was not changed")
                if morning is None or not morning.store.configured:
                    raise LiveBlocked("Morning durable market-data storage is unavailable")
                if not self.settings().aqte_live_allow_unvalidated_rules:
                    raise LiveBlocked("Morning rules are not validated; existing unvalidated-rule opt-in is required")
            self.state["morning_enabled"] = bool(enabled)
            self.proposals.clear()
            self.save("MORNING_APPROVAL", enabled=bool(enabled))
            self.wake()
            return self.status()

    def entry_reason(self, symbol, signal):
        """Read-only rule/risk checks shared by status and Controls; never calls the broker."""
        return self.entry_check(symbol, signal)[0]

    def entry_check(self, symbol, signal):
        """(block reason, planned levels): the exact limit/stop/target the controller would send for this signal."""
        reason = self.control_reason(symbol, signal)
        if reason:
            return reason, None
        try:
            self.config_guard()
            entry, risk = self.entry_levels(symbol, signal)
        except LiveBlocked as exc:
            return str(exc), None
        plan = {key: entry[key] for key in ("maximum", "stop", "target", "reward_risk", "quantity")}
        plan.update(risk=round(risk, 2), points=entry.get("points"))
        if self.setup_key(symbol, signal) in self.state["used"]:
            return "This strategy candle was already submitted", plan
        if time.time() < self.skip_until.get(symbol, 0):
            return "Entry retry cooldown after a transient price/quote check", plan
        return None, plan

    def loss_budget_reason(self, symbol: str, risk: float) -> str | None:
        today = day(time.time())
        trades = [trade for trade in self.state["trades"] if day(trade["entry_at"]) == today]
        cfg = self.settings()
        if risk > cfg.aqte_live_daily_loss + sum(trade["net_pnl"] for trade in trades):
            return "Trade exceeds remaining daily live loss budget"
        index_pnl = sum(trade["net_pnl"] for trade in trades if trade["symbol"] == symbol)
        budget = min(self.state["daily_controls"][symbol]["daily_loss"], cfg.aqte_live_daily_loss)
        if risk > budget + index_pnl:
            return "Trade exceeds remaining daily index loss budget"
        return None

    def record_entry_scan(self, blocks: dict[str, str], styles: dict[str, str | None]) -> None:
        now = time.time()
        self.entry_scan = dict(at=now, blocks=blocks, styles=styles)
        if now >= self.next_scan_audit:
            self.save("ENTRY_SCAN", **self.entry_scan)
            self.next_scan_audit = now + ENTRY_SCAN_AUDIT_SECONDS

    def daily_controls(self):
        with self.lock:
            snapshot = self.service().snapshot()
            aqte_state = {
                **self.state,
                "trades": [trade for trade in self.state["trades"] if trade.get("owner") not in SEPARATE_OWNERS],
                "daily_entries": [entry for entry in self.state["daily_entries"]
                                  if entry.get("owner") not in SEPARATE_OWNERS],
            }
            total = counts(self.state, time.time())
            result = {}
            for symbol, control in self.state["daily_controls"].items():
                selected = self.select_entry(symbol, snapshot["data"][symbol])
                signal = selected["signal"]
                entry = selected["check"][1] or signal.get("entry")
                count = counts(aqte_state, time.time(), symbol)
                reason = selected["check"][0]
                if not snapshot["recording"] or snapshot.get("fault"):
                    reason = "Market recorder unavailable"
                reached = "limit reached" in (reason or "").lower() or "cap reached" in (reason or "").lower()
                live = self.state.get("automation_on") and self.state["armed_day"] == day(time.time()) and not self.state["killed"]
                result[symbol] = dict(
                    config=control, **count,
                    remaining=max(0, control["max_trades"] - count["executed"] - count["reserved"]),
                    status="LIMIT REACHED" if reached else "ACTIVE" if live and not reason else "WAITING",
                    reason=reason or ("Ready; automation OFF or not armed" if not live else "Risk/broker checks required before entry"),
                    direction=(signal.get("intelligence") or {}).get("supertrend") or "UNKNOWN",
                    opportunity=dict(decision=signal["decision"], confidence=signal.get("confidence"),
                                     strategy=f'quick_scalp_{entry["points"]:g}' if entry and entry.get("points") else signal.get("strategy"),
                                     style=selected["style"],
                                     style_checks=selected["style_checks"],
                                     entry=entry, contract=signal.get("contract"),
                                     reasons=signal.get("reasons", [])),
                )
            cap = self.settings().aqte_live_max_trades
            return dict(data=result, account=dict(max_trades=cap, **total,
                        remaining=max(0, cap - total["executed"] - total["reserved"])),
                        editable=self.ready and not self.state.get("automation_on"),
                        limits_editable=self.ready, long_only=True)

    def update_control(self, symbol, config):
        with self.lock:
            if not self.ready:
                raise LiveBlocked("Live journal unavailable; preferences not saved")
            if self.state.get("automation_on"):
                raise LiveBlocked("Switch automation OFF before changing daily controls")
            if symbol not in SYMBOLS:
                raise LiveBlocked("Unsupported daily-control index")
            self.state["daily_controls"][symbol] = IndexControl(**config).model_dump()
            self.proposals.clear()
            self.save("DAILY_CONTROL_SAVED", symbol=symbol, config=self.state["daily_controls"][symbol])
            return self.daily_controls()

    def update_limit(self, symbol, maximum):
        with self.lock:
            if not self.ready:
                raise LiveBlocked("Live journal unavailable; limit not saved")
            if symbol not in SYMBOLS:
                raise LiveBlocked("Unsupported daily-control index")
            control = IndexControl(**{**self.state["daily_controls"][symbol], "max_trades": maximum})
            self.state["daily_controls"][symbol] = control.model_dump()
            self.proposals.clear()
            self.save("DAILY_LIMIT_SAVED", symbol=symbol, max_trades=maximum)
            return self.daily_controls()

    def service(self):
        if self.market is not None:
            return self.market
        from services.aqte_service import get_aqte_service
        return get_aqte_service()

    def config_guard(self):
        cfg = self.settings()
        if not self.ready:
            raise LiveBlocked("Live journal is unavailable")
        mode = (os.getenv("LIVE_DEPLOYMENT_MODE")
                or os.getenv("AQTE_LIVE_DEPLOYMENT_MODE") or "local").strip().lower()
        if mode == "production":
            local_urls = ("localhost", "127.0.0.1")
            configured_urls = (
                getattr(cfg, "frontend_url", ""),
                getattr(cfg, "cors_origins", ""),
                getattr(cfg, "redirect_url", ""),
            )
            if getattr(cfg, "debug", False) or any(
                    any(host in str(value).lower() for host in local_urls)
                    for value in configured_urls):
                raise LiveBlocked(
                    "Production broker execution requires non-local callback/origin URLs and DEBUG=false")
        if not cfg.aqte_live_enabled:
            raise LiveBlocked("LIVE_TRADE_ENABLED is false in centralized backend settings")
        if not cfg.force_outbound_ipv4:
            raise LiveBlocked("FORCE_OUTBOUND_IPV4 must be enabled")
        if any(os.getenv(name) for name in ("HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY",
                                            "https_proxy", "http_proxy", "all_proxy")):
            raise LiveBlocked("Proxy routing must be removed before verifying direct broker egress")
        try:
            expected = ipaddress.IPv4Address(cfg.aqte_live_static_ip)
        except ipaddress.AddressValueError as exc:
            raise LiveBlocked("LIVE_STATIC_IP must be a valid public IPv4 address") from exc
        if not expected.is_global:
            raise LiveBlocked("Configured static IP must be a public IPv4 address")
        return cfg

    def checked_outbound_ip(self):
        try:
            return self.ip_check()
        except requests.RequestException as exc:
            raise LiveBlocked(
                f"Backend outbound IP verification unavailable ({type(exc).__name__}); live entries remain blocked"
            ) from exc

    def book(self, broker):
        """Split Kite's account into AQTE-owned exposure/orders and the owner's own trades.

        AQTE only buys with its E tag, so its share of a position is its tagged net fills, capped by
        what Kite still holds. Everything else (manual or other-app trades) is the owner's and only
        marks that contract busy: AQTE never cancels, modifies, exits or adds to it.
        """
        orders = broker.orders()
        positions = [p for p in broker.positions()["net"] if int(p["quantity"])]
        held = {}
        for order in orders:
            filled = int(order.get("filled_quantity") or 0)
            if not filled or not algo_order(order):
                continue
            key = (order["exchange"], order["tradingsymbol"], order["product"])
            if order["transaction_type"] == "SELL":
                held[key] = held.get(key, 0) - filled
            elif str(order.get("tag")).endswith("E"):
                held[key] = held.get(key, 0) + filled
        owned, busy = [], set()
        for position in positions:
            quantity = int(position["quantity"])
            mine = max(0, min(quantity, held.get(
                (position.get("exchange"), position.get("tradingsymbol"), position.get("product")), 0)))
            if mine:
                owned.append({**position, "quantity": mine})
            if quantity != mine:
                busy.add(int(position["instrument_token"]))
        working = []
        for order in orders:
            if order["status"] in TERMINAL:
                continue
            if algo_order(order):
                working.append(order)
            elif order.get("instrument_token") is not None:
                busy.add(int(order["instrument_token"]))
        return dict(orders=orders, owned=owned, working=working, busy=busy)

    @staticmethod
    def own_clear(book):
        """Without an active trade, only AQTE's own untracked exposure/orders block; owner trades never do."""
        if book["owned"]:
            names = ", ".join(sorted({p["tradingsymbol"] for p in book["owned"]}))
            raise LiveBlocked(f"Untracked AQTE position in {names}; close it in Kite before new AQTE entries")
        if book["working"]:
            names = ", ".join(sorted({str(o.get("tradingsymbol")) for o in book["working"]}))
            raise LiveBlocked(f"AQTE order still working for {names}; wait for Kite to settle it")

    def preflight(self):
        with self.lock:
            self.check = None
            cfg = self.config_guard()
            if self.state["active"]:
                raise LiveBlocked("Reconcile active live trade before running entry preflight")
            ip = self.checked_outbound_ip()
            if ip != cfg.aqte_live_static_ip:
                raise LiveBlocked(f"Outbound IP {ip} does not match allowlisted IP {cfg.aqte_live_static_ip}")
            broker = self.broker()
            account = broker.profile()["user_id"]
            if not account:
                raise LiveBlocked("Broker account identity unavailable")
            self.own_clear(self.book(broker))
            self.check = {"ip": ip, "at": time.time(), "account": account,
                          "note": "Public IPv4 matched; Kite remains authoritative for broker IP permissions"}
            self.error = None
            self.save("PREFLIGHT_OK", ip=ip, account=account)
            return self.status()

    def arm(self):
        with self.lock:
            self.config_guard()
            if self.state["killed"]:
                raise LiveBlocked("Emergency stop is latched; operator review is required before rearming")
            if not self.check or not 0 <= time.time() - self.check["at"] <= 60:
                raise LiveBlocked("Run a successful preflight within 60 seconds before arming")
            if not session(time.time()):
                raise LiveBlocked("Arming is only permitted in the regular market session")
            self.state.update(armed_day=day(time.time()), automation_on=False, account=self.check["account"])
            self.save("ARMED", account=self.state["account"])
            return self.status()

    def entry_guard(self, broker, owner="AQTE"):
        cfg = self.config_guard()
        now = time.time()
        if owner == "QUANTEDGE":
            if not self.state.get("quantedge", {}).get("enabled"):
                raise LiveBlocked("QuantEdge Pro live approval is OFF; no new entry orders permitted")
        elif owner == "QUANTUMEDGE":
            if not self.state.get("quantumedge", {}).get("enabled"):
                raise LiveBlocked("QuantumEdge IntraDay master live approval is OFF")
        elif owner == "EXPIRYEDGE":
            if not self.expiryedge_enabled():
                raise LiveBlocked("Every 6 Algo Desk algo is OFF; no new entry orders permitted")
        elif owner == "EXPIRYEDGE_AI":
            if not getattr(cfg, "expiryedge_ai_live_enabled", False):
                raise LiveBlocked("ExpiryEdge AI live execution is disabled by LIVE_TRADE_ENABLED")
            if not self.expiryedge_ai_enabled():
                raise LiveBlocked("ExpiryEdge AI live approval is OFF; no new entry orders permitted")
        elif not self.state.get("automation_on"):
            raise LiveBlocked("Automated real trading is OFF; no new entry orders permitted")
        if self.state["killed"] or self.state["armed_day"] != day(now):
            raise LiveBlocked("Live trading is not armed for this session")
        if not session(now) or datetime.fromtimestamp(now, IST).hour * 60 + datetime.fromtimestamp(now, IST).minute >= 915:
            raise LiveBlocked("Live entries permitted only from 09:15 until 15:15 IST")
        active = self.state.get("active")
        if active and not (
            owner == "QUANTUMEDGE" and active.get("owner") == "QUANTUMEDGE"
            and len(self.quantumedge_positions()) < len(SYMBOLS)
        ):
            raise LiveBlocked("Only one live trade may be pending/open across all indices")
        if self.checked_outbound_ip() != cfg.aqte_live_static_ip:
            self.state["armed_day"] = None
            self.state["automation_on"] = False
            self.save("IP_MISMATCH_DISARMED")
            raise LiveBlocked("Backend outbound IP changed; live session disarmed")
        if broker.profile()["user_id"] != self.state["account"]:
            raise LiveBlocked("Broker account identity changed")
        book = self.book(broker)
        self.own_clear(book)
        trades = [t for t in self.state["trades"] if day(t["entry_at"]) == day(now)]
        if len(trades) >= cfg.aqte_live_max_trades:
            raise LiveBlocked("Maximum daily live trades reached")
        losses = 0
        for trade in reversed(trades):
            if trade["net_pnl"] >= 0:
                break
            losses += 1
        if losses >= cfg.aqte_live_max_losses:
            raise LiveBlocked("Consecutive live loss limit reached")
        pnl = sum(t["net_pnl"] for t in trades)
        if pnl <= -cfg.aqte_live_daily_loss:
            raise LiveBlocked("Daily live loss limit reached")
        return book

    def free_contract(self, symbol, signal, busy):
        """Never add AQTE to a contract the owner holds or has an order in: use the next liquid strike."""
        held = signal["contract"]
        if held["token"] not in busy:
            return signal
        market, side, tried = self.service(), signal["decision"][-2:], set(busy)
        while True:
            with market.lock:
                spot = market.engine.spot.get(symbol)
                picked = market.engine.pick(symbol, side, time.time(), spot, exclude=tried) if spot else None
            if picked is None:
                break
            _, contract, quote = picked
            tried.add(contract.token)
            limit = round_tick(quote.ask, contract.tick_size, up=True)
            candidate = {**signal, "contract": asdict(contract), "avoided": held["trading_symbol"], "entry": {
                **signal["entry"], "low": round_tick(quote.bid, contract.tick_size), "high": limit,
                "maximum": limit, "quantity": contract.lot_size}}
            if signal.get("source") == "morning":
                from services.aqte_morning import option_levels
                if quote.bid_quantity < contract.lot_size:
                    continue
                candidate["entry"], model = option_levels(
                    contract, quote, spot.price, signal["evidence"]["atr"], time.time(),
                    market.engine_config.risk_free_rate)
                candidate["evidence"] = {**signal["evidence"], "option": asdict(quote), "greeks": model}
            if self.control_reason(symbol, candidate):
                continue
            try:
                self.entry_levels(symbol, candidate)
            except EntrySkipped:
                continue
            return candidate
        raise EntrySkipped(f"You already hold {held['trading_symbol']} in Kite; no other liquid {side} strike fits. "
                           "Leaving your trade untouched and waiting for the next opportunity")

    def start_automation(self):
        """Standing ON: accepted any time; arms itself inside each weekday 09:15-15:15 IST window."""
        with self.lock:
            self.config_guard()
            if self.state["killed"]:
                raise LiveBlocked("Emergency stop is latched; operator review is required before restarting")
            if not self.state.get("automation_wanted"):
                self.state["automation_wanted"] = True
                self.save("AUTOMATION_REQUESTED", note="Stays ON until OFF or emergency stop")
            self.waiting = None
            self.next_activation = 0.0
            if entry_window(time.time()):
                self.try_activate()
            return self.status()

    def waiting_reason(self, now):
        if not entry_window(now):
            return MARKET_WAIT
        if self.state["active"]:
            return "Waiting for the open AQTE trade to finish before arming"
        return self.waiting or "Arming for today's session"

    def try_activate(self):
        now = time.time()
        try:
            if self.state["armed_day"] != day(now):
                self.preflight()
                self.arm()
            self.set_automation(True)
            self.waiting = None
            return True
        except Exception as exc:
            reason = str(exc) if isinstance(exc, LiveBlocked) else f"{type(exc).__name__}: {exc}"
            self.next_activation = now + ACTIVATION_RETRY_SECONDS
            if (self.state.get("automation_wanted") and not self.state["active"]
                    and not self.state.get("flatten_pending") and not self.state["killed"]):
                self.error = None
            if reason != self.waiting:
                self.waiting = reason
                logger.warning("AQTE auto trade ON is waiting: %s", reason)
                if self.ready:
                    try:
                        self.save("AUTOMATION_WAITING", reason=reason[:500])
                    except (sqlite3.Error, OSError, ValueError):
                        logger.exception("Could not persist automation waiting reason")
            return False

    def auto_activate(self):
        with self.lock:
            now = time.time()
            if (not self.state.get("automation_wanted") or self.state["killed"] or not self.ready or
                    self.state.get("flatten_pending") or self.state["active"] or
                    now < self.next_activation or not entry_window(now)):
                return
            if self.state.get("automation_on") and self.state["armed_day"] == day(now):
                return
            self.try_activate()

    def set_automation(self, enabled):
        with self.lock:
            if not enabled:
                self.state["automation_on"] = False
                self.state["automation_wanted"] = False
                self.waiting = None
                self.proposals.clear()
                self.save("AUTOMATION_OFF", note="New entries blocked; existing protection and exits continue")
                return self.status()
            self.config_guard()
            if self.state["killed"] or self.state["armed_day"] != day(time.time()):
                raise LiveBlocked("Complete IP preflight and explicitly arm today's live session before switching ON")
            if not session(time.time()):
                raise LiveBlocked("Automation can only start during the regular market session")
            dt = datetime.fromtimestamp(time.time(), IST)
            if dt.hour * 60 + dt.minute >= 915:
                raise LiveBlocked("No new automated entries after 15:15 IST")
            self.state["automation_on"] = True
            self.state["automation_wanted"] = True
            self.error = None
            self.save("AUTOMATION_ON", account=self.state["account"])
            return self.status()

    def automated_entry(self):
        with self.lock:
            if not self.state.get("automation_on"):
                return
            if self.state["armed_day"] != day(time.time()) or self.state["killed"]:
                self.state["automation_on"] = False
                self.save("AUTOMATION_SESSION_ENDED")
                return
            dt = datetime.fromtimestamp(time.time(), IST)
            if not session(time.time()) or dt.hour * 60 + dt.minute >= 915:
                self.state["automation_on"] = False
                self.save("AUTOMATION_ENTRY_CUTOFF")
                return
            if self.state["active"]:
                return
            snapshot = self.service().snapshot()
            if not snapshot["recording"] or snapshot.get("fault") or snapshot["risk"].get("killed"):
                raise LiveBlocked("Market recorder/risk state unavailable; automation stopped")
            selections = {symbol: self.select_entry(symbol, signal) for symbol, signal in snapshot["data"].items()}
            signals = {symbol: selected["signal"] for symbol, selected in selections.items()}
            blocks: dict[str, str] = {}
            scan: dict[str, set] = {}

            def busy():
                # One Kite book read per scan, and only once a candidate passes every local check.
                if "busy" not in scan:
                    scan["busy"] = self.book(self.broker())["busy"]
                return scan["busy"]

            for symbol in sorted(signals, key=lambda s: rank_key(signals[s]), reverse=True):
                signal = signals[symbol]
                reason = self.control_reason(symbol, signal)
                if reason:
                    blocks[symbol] = reason
                    continue
                if signal["decision"] not in ("BUY CE", "BUY PE") or not signal.get("entry"):
                    blocks[symbol] = "No confirmed LONG CE/PE opportunity"
                    continue
                if self.setup_key(symbol, signal) in self.state["used"]:
                    blocks[symbol] = "This strategy candle was already submitted"
                    continue
                if time.time() < self.skip_until.get(symbol, 0):
                    blocks[symbol] = "Entry retry cooldown: " + self.skip_reasons.get(symbol, "Transient price/quote check")
                    continue
                try:
                    proposal = self.proposal(symbol, busy)
                    self.confirm(proposal["id"])
                except EntrySkipped as exc:
                    # Price/quote moved between signal and broker checks: retry shortly, stay armed.
                    self.skip_until[symbol] = time.time() + ENTRY_RETRY_SECONDS
                    self.skip_reasons[symbol] = str(exc)
                    note = f"{symbol}: {exc}"
                    if note != self.entry_note:
                        logger.info("AQTE automated entry skipped: %s", note)
                    self.entry_note = note
                    blocks[symbol] = str(exc)
                    continue
                self.entry_note = None
                blocks[symbol] = "Entry submitted"
                for other in signals.keys() - blocks.keys():
                    blocks[other] = "Not attempted: one entry already submitted"
                break
            self.record_entry_scan(blocks, {symbol: selected["style"] for symbol, selected in selections.items()})

    def proposal(self, symbol, busy=None):
        with self.lock:
            self.config_guard()
            if not self.state.get("automation_on"):
                raise LiveBlocked("Automated real trading is OFF")
            if self.state["armed_day"] != day(time.time()) or self.state["killed"]:
                raise LiveBlocked("Arm the live session first")
            market = self.service()
            snapshot = market.snapshot()
            signal = self.effective(symbol, snapshot["data"][symbol])
            if not snapshot["recording"] or signal["decision"] not in ("BUY CE", "BUY PE") or not signal["entry"]:
                raise EntrySkipped("No fresh risk-checked AQTE setup for this index")
            reason = self.control_reason(symbol, signal)
            if reason:
                raise EntrySkipped(reason)
            # The strategy candle stays the engine's setup even if the owner's trade moves AQTE to another strike.
            setup_key = self.setup_key(symbol, signal)
            # Known premium/risk/budget skips must not spend a broker request.
            self.entry_levels(symbol, signal)
            if busy is None:
                busy = self.book(self.broker())["busy"]
            elif callable(busy):
                busy = busy()
            signal = self.free_contract(symbol, signal, busy)
            with market.lock:
                quote = market.engine.options.get(signal["contract"]["token"])
                if not market.engine.fresh(quote, time.time()):
                    raise EntrySkipped("Option quote stale")
            now = time.time()
            entry, risk = self.entry_levels(symbol, signal)
            self.proposals = {key: value for key, value in self.proposals.items() if value["expires_at"] > now}
            key = uuid4().hex
            result = {"id": key, "symbol": symbol, "contract": signal["contract"],
                      "strategy": f'quick_scalp_{entry["points"]:g}' if "points" in entry else signal.get("strategy"),
                      "entry": entry, "risk": round(risk, 2), "signal_at": signal["at"], "owner": "AQTE",
                      "expires_at": now + 15, "setup_key": setup_key}
            result["execution_context"] = capture_context(signal, result["strategy"], entry)
            if signal.get("avoided"):
                result["avoided"] = signal["avoided"]
            self.proposals[key] = copy.deepcopy(result)
            return result

    def quantedge_candidate(self, symbol, busy=None):
        if busy is None:
            busy = self.book(self.broker())["busy"]
        elif callable(busy):
            busy = busy()
        return build_candidate(self.service(), symbol, time.time(), self.state["quantedge"]["lots"],
                              busy, self.costs, max_risk=500)

    def quantedge_proposal(self, symbol, busy=None):
        with self.lock:
            self.config_guard()
            qep = self.state["quantedge"]
            if not qep["enabled"]:
                raise LiveBlocked("QuantEdge Pro separate live approval is OFF")
            if self.state["armed_day"] != day(time.time()) or self.state["killed"]:
                raise LiveBlocked("Complete existing broker preflight and arm the live session first")
            if self.state["active"]:
                raise EntrySkipped("The shared execution manager already has an active trade")
            entries = [entry for entry in self.state["daily_entries"]
                       if entry.get("owner") == "QUANTEDGE" and day(entry["at"]) == day(time.time())]
            trades = [trade for trade in self.state["trades"]
                      if trade.get("owner") == "QUANTEDGE" and day(trade["entry_at"]) == day(time.time())]
            if len(entries) >= 5:
                raise EntrySkipped("QuantEdge Pro daily trade limit reached (5)")
            if sum(trade["net_pnl"] for trade in trades) <= -1500:
                raise EntrySkipped("QuantEdge Pro daily loss limit reached (INR 1500)")
            signal = self.quantedge_candidate(symbol, busy)
            if signal.get("decision") not in ("BUY CE", "BUY PE") or not signal.get("entry"):
                raise EntrySkipped(signal.get("reason") or "No qualified QuantEdge Pro breakout")
            if signal["setup_key"] in self.state["used"]:
                raise EntrySkipped("This QuantEdge Pro candle was already submitted")
            now = time.time()
            self.proposals = {key: value for key, value in self.proposals.items() if value["expires_at"] > now}
            result = {
                "id": uuid4().hex,
                "owner": "QUANTEDGE",
                "symbol": symbol,
                "contract": signal["contract"],
                "strategy": signal["strategy"],
                "entry": signal["entry"],
                "risk": signal["risk"],
                "signal_at": signal["signal_at"],
                "expires_at": now + 15,
                "setup_key": signal["setup_key"],
                "execution_context": {
                    "strategy_name": "Super Candle + Bollinger Breakout",
                    "entry_engine": "QuantEdge Pro Independent Rules",
                    "reason": signal["reason"],
                    "supporting_engines": [],
                    "confidence": None,
                    "captured_at": now,
                },
            }
            self.proposals[result["id"]] = copy.deepcopy(result)
            return result

    def quantedge_loss_budget_reason(self, risk):
        trades = [trade for trade in self.state["trades"]
                  if trade.get("owner") == "QUANTEDGE" and day(trade["entry_at"]) == day(time.time())]
        pnl = sum(trade["net_pnl"] for trade in trades)
        if pnl <= -1500:
            return "QuantEdge Pro daily loss limit reached (INR 1500)"
        if pnl - risk <= -1500:
            return "QuantEdge Pro planned stop risk would breach its INR 1500 daily loss limit"
        return None

    def quantedge_status(self):
        with self.lock:
            qep = self.state["quantedge"]
            now = time.time()
            entries = [entry for entry in self.state["daily_entries"]
                       if entry.get("owner") == "QUANTEDGE" and day(entry["at"]) == day(now)]
            trades = [trade for trade in self.state["trades"]
                      if trade.get("owner") == "QUANTEDGE" and day(trade["entry_at"]) == day(now)]
            signals = {}
            for symbol in SYMBOLS:
                try:
                    signals[symbol] = self.quantedge_candidate(symbol, set())
                except (KeyError, TypeError, ValueError) as exc:
                    signals[symbol] = {"decision": "WAIT", "reason": f"Signal unavailable ({type(exc).__name__})"}
            active = self.state.get("active")
            hybrid = self.quantedge_hybrid.status(now)
            return {
                "generated_at": now,
                "ready": self.ready,
                "enabled": qep["enabled"],
                "armed": self.state["armed_day"] == day(now) and not self.state["killed"],
                "entry_window": entry_window(now),
                "lots": qep["lots"],
                "risk_per_trade": 500,
                "daily_loss_limit": 1500,
                "max_trades": 5,
                "daily_trades": len(entries),
                "daily_pnl": round(sum(trade["net_pnl"] for trade in trades), 2),
                "active": copy.deepcopy(active) if active and active.get("owner") == "QUANTEDGE" else None,
                "hybrid_ai": hybrid,
                "error": qep.get("error"),
                "signals": signals,
            }

    def set_quantedge_config(self, lots):
        with self.lock:
            if not self.ready:
                raise LiveBlocked("Live journal unavailable; QuantEdge Pro settings were not saved")
            if type(lots) is not int or not 1 <= lots <= 5:
                raise LiveBlocked("QuantEdge Pro lots must be an integer from 1 through 5")
            if self.state["quantedge"]["enabled"] or self.state.get("automation_on") or self.state["active"]:
                raise LiveBlocked("Stop automated entries and wait for the active trade to finish before changing lots")
            self.state["quantedge"]["lots"] = lots
            self.proposals = {key: value for key, value in self.proposals.items()
                              if value.get("owner") != "QUANTEDGE"}
            self.save("QUANTEDGE_CONFIG_SAVED", lots=lots)
            return self.quantedge_status()

    def set_quantedge_approval(self, enabled):
        with self.lock:
            if type(enabled) is not bool:
                raise LiveBlocked("QuantEdge Pro approval must be an explicit boolean")
            if not self.ready:
                raise LiveBlocked("Live journal unavailable; QuantEdge Pro approval was not changed")
            if enabled:
                self.config_guard()
                if self.state["killed"] or self.state.get("flatten_pending"):
                    raise LiveBlocked("Resolve the emergency stop before enabling QuantEdge Pro")
            self.state["quantedge"]["enabled"] = enabled
            if enabled:
                self.state["quantedge"].pop("error", None)
                self.quantedge_next_activation = 0.0
            else:
                self.state["quantedge"]["error"] = None
                self.quantedge_next_activation = 0.0
            self.proposals = {key: value for key, value in self.proposals.items()
                              if value.get("owner") != "QUANTEDGE"}
            self.save("QUANTEDGE_APPROVAL_ON" if enabled else "QUANTEDGE_APPROVAL_OFF",
                      lots=self.state["quantedge"]["lots"])
            return self.quantedge_status()

    def quantedge_activate(self, now):
        if self.state["armed_day"] == day(now) and not self.state["killed"]:
            return True
        if (self.state["killed"] or self.state.get("flatten_pending") or self.state["active"] or
                not entry_window(now) or now < self.quantedge_next_activation):
            return False
        try:
            self.preflight()
            self.arm()
        except LiveBlocked as exc:
            reason = str(exc)
            self.quantedge_next_activation = now + ACTIVATION_RETRY_SECONDS
            if reason != self.state["quantedge"].get("error"):
                self.state["quantedge"]["error"] = reason
                self.save("QUANTEDGE_WAITING", reason=reason[:500])
            return False
        self.quantedge_next_activation = 0.0
        if self.state["quantedge"].pop("error", None) is not None:
            self.save("QUANTEDGE_READY")
        return True

    def request_quantedge_exit(self, trade_id):
        with self.lock:
            active = self.state.get("active")
            if not active or active.get("owner") != "QUANTEDGE" or active["id"] != trade_id:
                raise LiveBlocked("The selected QuantEdge Pro trade is no longer active")
            self.request_exit(trade_id)
            return self.quantedge_status()

    def automated_quantedge_entry(self):
        with self.lock:
            now = time.time()
            if not self.state["quantedge"]["enabled"] or self.state["active"] or not entry_window(now):
                return
            qualified = []
            present = set()
            candidates_by_symbol = {}
            for symbol in SYMBOLS:
                candidate = self.quantedge_candidate(symbol, set())
                candidates_by_symbol[symbol] = candidate
                setup_key = candidate.get("setup_key")
                if candidate.get("side") in ("CE", "PE") and setup_key:
                    present.add(setup_key)
                    if setup_key in self.state["used"]:
                        continue
                    if candidate.get("decision") == "WAIT":
                        self.record_quantedge_opportunity(candidate, "REJECTED", candidate.get("reason") or
                                                          "Live option or risk checks did not pass")
                        continue
                if candidate.get("decision") not in ("BUY CE", "BUY PE"):
                    continue
                metrics = candidate["metrics"]
                rank = (candidate["signal_at"], metrics["volume_ratio"], metrics["body_ratio"],
                        -candidate["spread_fraction"], -candidate["risk"])
                qualified.append((rank, symbol, candidate))
            self.quantedge_hybrid.market_context(candidates_by_symbol, now)
            for key, previous in list(self.opportunities.items()):
                if previous.get("owner") == "QUANTEDGE" and key not in present and previous.get("state") in (
                    "REJECTED", "MISSED"
                ):
                    record = {**previous, "state": "EXPIRED", "at": time.time(),
                              "reason": f"QuantEdge Pro candle is no longer eligible; last decision: {previous['reason']}"}
                    self.save("OPPORTUNITY", record=record)
                    self.opportunities[key] = record
            if not qualified:
                return
            if not self.quantedge_activate(now):
                return
            busy = self.book(self.broker())["busy"]
            for _, symbol, candidate in sorted(qualified, key=lambda item: item[0], reverse=True):
                setup_key = candidate["setup_key"]
                approved = self.quantedge_hybrid.submit(
                    candidate,
                    now,
                    revalidate=lambda fresh, at, symbol=symbol: self.quantedge_candidate(symbol, set()),
                )
                if not approved.get("approved"):
                    self.record_quantedge_opportunity(
                        candidate,
                        "PENDING" if approved.get("state") == "PENDING" else "REJECTED",
                        approved.get("reason") or "Awaiting lightweight AI approval",
                    )
                    continue
                self.publish_quantedge_event(
                    "SIGNAL_GENERATED",
                    f'{symbol} {candidate["decision"]} breakout qualified and AI-approved; checking live execution gates',
                    "success", setup_key, symbol,
                )
                try:
                    proposal = self.quantedge_proposal(symbol, busy)
                    self.confirm(proposal["id"])
                    self.record_quantedge_opportunity(
                        candidate, "ACCEPTED", "Entry intent persisted; broker fills are reconciled separately"
                    )
                    return
                except EntrySkipped as exc:
                    self.record_quantedge_opportunity(candidate, "REJECTED", str(exc))
                    continue
                except LiveBlocked as exc:
                    self.record_quantedge_opportunity(candidate, "REJECTED", str(exc))
                    raise

    def record_quantedge_opportunity(self, candidate, state, reason):
        key = candidate["setup_key"]
        previous = self.opportunities.get(key)
        if previous and (previous.get("state"), previous.get("reason")) == (state, reason):
            return
        active = self.state.get("active") or {}
        record = {
            "key": key,
            "owner": "QUANTEDGE",
            "symbol": candidate["symbol"],
            "style": "quantedge",
            "strategy": candidate.get("strategy") or "super_candle_bollinger_breakout_v1",
            "state": state,
            "reason": reason,
            "at": time.time(),
            "first_at": previous["first_at"] if previous else time.time(),
            "signal_at": candidate.get("signal_at"),
            "score": (candidate.get("metrics") or {}).get("volume_ratio"),
            "reward_risk": (candidate.get("entry") or {}).get("reward_risk"),
            "expected_value": None,
            "expected_value_reason": "No validated/calibrated probability model",
            "broker_order_id": active.get("entry_id") if active.get("setup_key") == key else None,
        }
        self.save("OPPORTUNITY", record=record)
        self.opportunities[key] = record
        self.metrics.increment(f"quantedge.opportunities.{state.lower()}")

    @staticmethod
    def publish_quantedge_event(event_type, message, severity, key, instrument):
        from services.engine_events import get_engine_event_service

        get_engine_event_service().publish_threadsafe(
            event_type, message, instrument=instrument, severity=severity, source="quantedge_pro",
            idempotency_key=f"quantedge-pro:{event_type}:{key}",
        )

    def scan_quantedge(self):
        try:
            self.automated_quantedge_entry()
        except Exception as exc:
            reason = f"{type(exc).__name__}: {exc}"
            with self.lock:
                self.state["quantedge"]["enabled"] = False
                self.state["quantedge"]["error"] = reason
                self.proposals = {key: value for key, value in self.proposals.items()
                                  if value.get("owner") != "QUANTEDGE"}
                self.save("QUANTEDGE_SCAN_BLOCKED", reason=reason[:500])
            logger.exception("QuantEdge Pro entry scan disarmed; AQTE execution remains separate")

    def quantumedge_daily_budget(self, now: float) -> float:
        daily_limit = self.state["quantumedge"]["daily_loss_limit"]
        pnl = sum(trade["net_pnl"] for trade in self.state["trades"]
                  if trade.get("owner") == "QUANTUMEDGE" and day(trade["entry_at"]) == day(now))
        reserved = 0.0
        for trade in self.quantumedge_positions():
            risk = trade.get("risk")
            if isinstance(risk, (int, float)) and math.isfinite(risk) and risk > 0:
                reserved += risk
                continue
            entry = float(trade.get("entry_price") or trade.get("limit") or 0)
            stop = float(trade.get("initial_stop") or trade.get("stop") or 0)
            quantity = int(trade.get("filled") or trade.get("quantity") or 0)
            if entry > stop > 0 and quantity > 0:
                reserved += (entry - stop) * quantity + self.costs(entry, quantity) + self.costs(stop, quantity)
        return max(0, daily_limit + pnl - reserved)

    def quantumedge_loss_budget_reason(self, risk):
        budget = self.quantumedge_daily_budget(time.time())
        if not budget:
            return (f"QuantumEdge IntraDay daily loss limit reached "
                    f"(INR {self.state['quantumedge']['daily_loss_limit']})")
        if risk >= budget:
            return (f"Planned risk ₹{risk:,.2f} would breach the QuantumEdge-only daily loss limit "
                    f"(remaining budget ₹{budget:,.2f})")
        return None

    def quantumedge_candidate(self, symbol: str, busy: set[int] | Callable[[], set[int]] | None = None):
        cfg = self.state["quantumedge"]["indices"][symbol]
        if not cfg["enabled"]:
            return {"decision": "WAIT", "symbol": symbol, "reason": f"{symbol} engine disabled"}
        if busy is None:
            busy = self.book(self.broker())["busy"]
            if not isinstance(busy, set):
                raise LiveBlocked("Broker exposure check did not return a set of busy contracts")
        elif callable(busy):
            busy = busy()
        now = time.time()
        budget = self.quantumedge_daily_budget(now)
        if not budget:
            return {"decision": "WAIT", "symbol": symbol, "reason": "QuantumEdge-only daily loss limit reached"}
        candidate = self.quantumedge.evaluate(
            self.service(), symbol, now, cfg["lots"], cfg["risk_per_lot"],
            busy, self.costs, daily_budget=budget)
        if candidate.get("decision") in ("BUY CE", "BUY PE"):
            market = self.service()
            with market.lock:
                engine = market.engine
                future = engine.future.get(symbol)
                bars = [
                    bar for bar in engine.book.closed.get(("future", future.token, 60), ())
                    if bar["at"] + 60 <= now and session(bar["at"]) and day(bar["at"]) == day(now)
                ] if future is not None else []
                spot = engine.spot.get(symbol)
                contract_data = candidate.get("contract") or {}
                contract = engine.contracts.get(contract_data.get("token"))
                quote = engine.options.get(contract_data.get("token")) if contract_data else None
            pcr = None
            try:
                from services.pcr_service import _PCR_CACHE
                pcr = _PCR_CACHE.get(symbol)
            except (ImportError, AttributeError):
                pcr = None
            order_flow = None
            try:
                from services.order_flow_engine import order_flow_engine
                order_flow = order_flow_engine.live_summary(symbol)
            except (ImportError, AttributeError):
                order_flow = None
            institutional = self.quantumedge_institutional.evaluate(
                symbol=symbol, now=now, candidate=candidate, bars_1m=bars,
                spot=spot, future=future, contract=asdict(contract) if contract is not None else None,
                quote=quote, pcr=pcr, order_flow=order_flow,
            )
            candidate["institutional"] = institutional
            if (institutional["mode"] == "live_gate"
                    and institutional["permission"] != "ALLOW"):
                candidate = {
                    "decision": "WAIT",
                    "symbol": symbol,
                    "reason": "Institutional live gate: " + "; ".join(institutional["vetoes"]),
                    "institutional": institutional,
                    "setup_key": candidate.get("setup_key"),
                }
        if candidate.get("decision") in ("BUY CE", "BUY PE"):
            candidate["advisory"] = self.quantumedge_advisory(symbol, candidate.get("side"))
        return candidate

    def quantumedge_advisory(self, symbol, side):
        """Read the existing twelve AQTE engines without granting them order authority."""
        market = self.service()
        evaluators = getattr(market, "evaluators", None)
        now = time.time()
        cards = []
        if evaluators is not None:
            published = evaluators.snapshot()
            if isinstance(published, dict):
                with market.lock:
                    future = market.engine.future.get(symbol)
                    revision = (market.engine.book.revisions[("future", future.token, 60)]
                                if future is not None else None)
                if future is not None:
                    for engine in ENGINES:
                        key = (symbol, engine[1])
                        state = published.get(key)
                        card = (state or {}).get("card") if isinstance(state, dict) else None
                        if not isinstance(card, dict):
                            continue
                        if (card.get("valid_until", 0) < now or card.get("source_token") != future.token
                                or card.get("source_revision") != revision):
                            continue
                        cards.append({
                            "id": card.get("id"), "key": card.get("key"), "name": card.get("name"),
                            "status": card.get("status"), "side": card.get("side"),
                            "score": card.get("score"), "authority": card.get("authority"),
                        })
        aligned = [card for card in cards
                   if card.get("status") == "SATISFIED" and card.get("side") == side]
        opposed = [card for card in cards
                   if card.get("status") == "SATISFIED" and card.get("side") not in (None, side)]
        advanced = self.quantumedge_advanced_advisory(symbol, side)
        cards.extend(advanced["engines"])
        aligned.extend(card for card in advanced["engines"]
                       if card.get("status") == "SATISFIED" and card.get("side") == side)
        opposed.extend(card for card in advanced["engines"]
                       if card.get("status") == "SATISFIED" and card.get("side") not in (None, side))
        supporting = sorted(card["name"] for card in aligned if card.get("name"))
        conflicting = sorted(card["name"] for card in opposed if card.get("name"))
        return {
            "available": bool(cards), "authority": "SHADOW", "engine_count": len(cards),
            "aligned": len(aligned), "opposed": len(opposed), "supporting": supporting,
            "conflicting": conflicting, "engines": cards, "advanced": advanced,
            "reason": "Advisory evidence only; QuantumEdge order rules remain authoritative"
            if cards else "Awaiting fresh independent engine evaluations",
        }

    @staticmethod
    def quantumedge_advanced_advisory(symbol, side):
        from services.order_flow_engine import order_flow_engine
        from services.smc_service import get_smc_service

        engines = []
        smc_state = get_smc_service().get_snapshot().get(symbol)
        smc = smc_state if isinstance(smc_state, dict) else {}
        smc_fresh = False
        if smc and smc.get("dataSource") == "LIVE":
            try:
                smc_at = datetime.fromisoformat(str(smc.get("timestamp"))).timestamp()
                smc_fresh = 0 <= time.time() - smc_at <= 15
            except (TypeError, ValueError, OverflowError):
                smc_fresh = False
        if not smc_fresh:
            smc = {}
        expected_side = side

        def smc_card(key, name, direction, score, detail):
            matched = "CE" if direction == "BULLISH" else "PE" if direction == "BEARISH" else None
            engines.append({
                "id": len(engines) + 101, "key": key, "name": name,
                "status": "SATISFIED" if matched else "MONITORING",
                "side": matched, "score": score, "authority": "ADVISORY",
                "detail": detail,
            })

        sweeps = (smc.get("liquidity") or {}).get("sweeps") or ()
        recent_sweep = next((
            sweep for sweep in sweeps
            if isinstance(sweep, dict) and sweep.get("trapConfirmed")
        ), None)
        if recent_sweep:
            sweep_side = recent_sweep.get("side")
            direction = "BULLISH" if sweep_side == "SSL" else "BEARISH" if sweep_side == "BSL" else None
            smc_card(
                "advanced_liquidity_sweep", "SMC Liquidity Sweep", direction,
                100 if direction else None, recent_sweep.get("read"),
            )

        pools = (smc.get("liquidity") or {}).get("pools") or ()
        nearest_pool = min(
            (pool for pool in pools if isinstance(pool, dict) and pool.get("distancePct") is not None),
            key=lambda pool: abs(float(pool["distancePct"])), default=None,
        )
        if nearest_pool:
            direction = "BULLISH" if nearest_pool.get("side") == "BSL" else "BEARISH"
            smc_card(
                "advanced_liquidity_run", "SMC Liquidity Run", direction, 100,
                f'{nearest_pool.get("kind")} at {nearest_pool.get("level")}',
            )

        fvgs = (smc.get("zones") or {}).get("fvgs") or ()
        open_fvg = next((
            fvg for fvg in fvgs
            if isinstance(fvg, dict) and fvg.get("state") == "OPEN" and fvg.get("side") in ("BULLISH", "BEARISH")
        ), None)
        if open_fvg:
            smc_card(
                "advanced_fvg", "SMC FVG Imbalance", open_fvg.get("side"), 100,
                f'{open_fvg.get("side")} {open_fvg.get("low")}–{open_fvg.get("high")}',
            )

        flow = order_flow_engine.live_summary(symbol)
        if isinstance(flow, dict):
            age = max(0.0, time.time() - float(flow.get("at") or 0))
            imbalance = flow.get("five_level_depth_imbalance")
            buy_volume = float(flow.get("estimated_buy_aggressor_volume") or 0)
            sell_volume = float(flow.get("estimated_sell_aggressor_volume") or 0)
            flow_total = buy_volume + sell_volume
            aggressor_imbalance = ((buy_volume - sell_volume) / flow_total) if flow_total else None
            direction = None
            if age <= 10 and isinstance(imbalance, (int, float)):
                combined = imbalance * 0.6 + (aggressor_imbalance or 0.0) * 0.4
                if combined >= 0.10:
                    direction = "BULLISH"
                elif combined <= -0.10:
                    direction = "BEARISH"
            smc_card(
                "advanced_order_flow", "Advanced Estimated Order Flow", direction,
                round(abs((aggressor_imbalance or imbalance or 0) * 100)), 
                f'age {age:.1f}s; depth/aggressor estimates; data gaps '
                f'{"present" if flow.get("volume_data_gap") else "absent"}',
            )

        supporting = [card["name"] for card in engines
                      if card.get("status") == "SATISFIED" and card.get("side") == expected_side]
        conflicting = [card["name"] for card in engines
                       if card.get("status") == "SATISFIED"
                       and card.get("side") not in (None, expected_side)]
        return {
            "smc_verdict": smc.get("verdict"), "smc_confidence": smc.get("confidence"),
            "supporting": supporting, "conflicting": conflicting, "engines": engines,
            "smc_available": bool(smc), "order_flow_available": isinstance(flow, dict),
        }

    def quantumedge_proposal(self, symbol, busy=None):
        with self.lock:
            self.config_guard()
            if not self.state["quantumedge"]["enabled"]:
                raise LiveBlocked("QuantumEdge IntraDay master live approval is OFF")
            slot_reason = self.quantumedge_slot_reason(symbol)
            if slot_reason:
                raise EntrySkipped(slot_reason)
            signal = self.quantumedge_candidate(symbol, busy)
            if signal.get("decision") not in ("BUY CE", "BUY PE") or not signal.get("entry"):
                raise EntrySkipped(signal.get("reason") or "No qualified QuantumEdge signal")
            proposal = {
                "id": uuid4().hex, "owner": "QUANTUMEDGE", "symbol": symbol,
                "contract": signal["contract"], "strategy": signal["strategy"],
                "entry": signal["entry"], "risk": signal["risk"],
                "signal_at": signal["signal_at"], "expires_at": time.time() + 15,
                "setup_key": signal["setup_key"],
                "side": signal["contract"]["side"],
                **({"futures_invalidation": copy.deepcopy(signal["futures_invalidation"])}
                   if signal.get("futures_invalidation") else {}),
                "ml_features": signal.get("ml_features", ()),
                "advisory": copy.deepcopy(signal.get("advisory")),
                "execution_context": {
                    "strategy_name": signal.get("strategy_name") or signal["strategy"],
                    "entry_engine": "QuantumEdge IntraDay independent engine",
                    "reason": signal["reason"],
                    **({"futures_invalidation": copy.deepcopy(signal["futures_invalidation"])}
                       if signal.get("futures_invalidation") else {}),
                    "supporting_engines": list((signal.get("advisory") or {}).get("supporting") or []),
                    "confidence": self.quantumedge.last_result.get(symbol, {}).get("confidence"),
                    "captured_at": time.time(),
                },
            }
            self.proposals[proposal["id"]] = copy.deepcopy(proposal)
            return proposal

    def quantumedge_proposal_for_approval(self, approved, busy):
        if self.quantumedge.ml.mode not in ("off", "shadow"):
            if approved.get("ml", {}).get("state") != "PASS" or not self.quantumedge.ml.status(time.time())["ready"]:
                raise EntrySkipped("QuantumEdge requires a current LightGBM pass before execution")
        fresh = self.quantumedge_proposal(approved["symbol"], busy)
        entry, approved_entry = fresh["entry"], approved["entry"]
        if fresh["setup_key"] != approved["setup_key"]:
            reason = "strategy candle changed"
        elif fresh["contract"] != approved["contract"]:
            reason = "option contract changed"
        elif fresh.get("futures_invalidation") != approved.get("futures_invalidation"):
            reason = "price-action stop changed"
        elif entry["quantity"] != approved_entry["quantity"]:
            reason = "quantity changed"
        elif entry["maximum"] > approved_entry["maximum"]:
            reason = "entry price increased above the approved limit"
        elif fresh["risk"] > approved["risk"]:
            reason = "risk increased above the approved estimate"
        else:
            reason = None
        if reason:
            self.proposals.pop(fresh["id"], None)
            raise EntrySkipped(f"AI-approved signal changed before execution: {reason}")
        fresh["execution_context"]["quantumedge_ml"] = approved["ml"]
        self.proposals[fresh["id"]] = copy.deepcopy(fresh)
        return fresh

    def quantumedge_active(self):
        active = self.state.get("active")
        if not active or active.get("owner") != "QUANTUMEDGE":
            return None
        return self.quantumedge_position(active)

    def quantumedge_position(self, active):
        result = copy.deepcopy(active)
        market = self.service()
        with market.lock:
            token = active.get("contract", {}).get("token")
            tick = market.engine.options.get(token) if token is not None else None
            fresh = market.engine.fresh(tick, time.time())
            ltp = float(tick.price) if tick is not None and fresh else None
        open_quantity = max(0, int(active.get("filled", 0)) - int(active.get("exited", 0)))
        entry_price = float(active.get("entry_price") or 0)
        result["ltp"] = ltp
        result["ltp_received_at"] = tick.received if ltp is not None else None
        result["unrealized"] = (
            round((ltp - entry_price) * open_quantity, 2)
            if ltp is not None and open_quantity > 0 and entry_price > 0 else None
        )
        return result

    def quantumedge_open_positions(self):
        return [self.quantumedge_position(active) for active in self.quantumedge_positions()]

    def quantumedge_status(self):
        with self.lock:
            from services.auth_state_machine import auth_state_manager
            from services.market_session_controller import IST as SESSION_IST

            cfg = self.state["quantumedge"]
            now = time.time()
            session_now = datetime.fromtimestamp(now, SESSION_IST)
            minute = session_now.hour * 60 + session_now.minute
            trading_day = session_now.weekday() < 5
            from services.market_session_controller import NSE_HOLIDAYS
            trading_day = trading_day and session_now.strftime("%Y-%m-%d") not in NSE_HOLIDAYS
            if not trading_day:
                market_phase = "CLOSED"
                market_detail = "Exchange closed: weekend or holiday"
            elif 9 * 60 <= minute < 9 * 60 + 8:
                market_phase = "PRE_OPEN"
                market_detail = "09:00–09:08 IST: pre-open order collection"
            elif 9 * 60 + 8 <= minute < 9 * 60 + 15:
                market_phase = "AUCTION_FREEZE"
                market_detail = "09:08–09:15 IST: auction matching / price discovery"
            elif 9 * 60 + 15 <= minute < 15 * 60 + 15:
                market_phase = "NORMAL"
                market_detail = "09:15–15:15 IST: normal QuantumEdge entry window"
            elif 15 * 60 + 15 <= minute < 15 * 60 + 30:
                market_phase = "CLOSING_AUCTION"
                market_detail = "15:15–15:30 IST: closing auction; manage only"
            elif 15 * 60 + 50 <= minute < 16 * 60:
                market_phase = "POST_MARKET"
                market_detail = "15:50–16:00 IST: post-market equities window; options entries disabled"
            else:
                market_phase = "CLOSED"
                market_detail = "Outside NSE/BSE trading sessions; QuantumEdge will resume automatically"
            market = self.service()
            with market.lock:
                engine = market.engine
                market_feed_connected = (
                    market.started
                    and market.feed_connected is True
                    and not market.failed.is_set()
                )
                due = self.quantumedge_institutional.due_outcomes(now)
                for item in due:
                    payload = item["payload"]
                    candidate = payload.get("candidate") or {}
                    contract = candidate.get("contract") or {}
                    token = contract.get("token")
                    quote = engine.options.get(token) if type(token) is int else None
                    observed_ltp = getattr(quote, "price", None) if quote is not None else None
                    entry = (candidate.get("entry") or {}).get("maximum")
                    if (type(observed_ltp) in (int, float) and math.isfinite(observed_ltp)
                            and type(entry) in (int, float) and math.isfinite(entry) and entry > 0):
                        return_pct = round((float(observed_ltp) - float(entry)) / float(entry) * 100, 4)
                        outcome = {
                            "status": "OBSERVED",
                            "option_entry": entry,
                            "option_ltp": observed_ltp,
                            "option_return_pct": return_pct,
                            "observed_at": now,
                            "price_source": "ZERODHA_OPTION_QUOTE",
                        }
                    else:
                        outcome = {
                            "status": "UNAVAILABLE",
                            "reason": "No fresh option quote at institutional outcome horizon",
                            "observed_at": now,
                        }
                    self.quantumedge_institutional.record_outcome(item["id"], now, outcome)
            signals = {}
            for symbol in SYMBOLS:
                try:
                    signals[symbol] = self.quantumedge_candidate(symbol, set())
                except (KeyError, TypeError, ValueError) as exc:
                    signals[symbol] = {
                        "decision": "WAIT", "symbol": symbol,
                        "reason": f"Signal unavailable ({type(exc).__name__})",
                    }
            active = self.quantumedge_active()
            positions = self.quantumedge_open_positions()
            position_symbols = {position["symbol"] for position in positions}
            auth_connected = auth_state_manager.is_authenticated
            zerodha_connected = auth_connected and market_feed_connected
            for symbol, signal in signals.items():
                ai_result = self.quantumedge.last_result.get(symbol) or {}
                same_setup = ai_result.get("setup_key") == signal.get("setup_key")
                budget_reason = (self.quantumedge_loss_budget_reason(signal["risk"])
                                 if "risk" in signal else None)
                attempt_block = self.quantumedge_entry_blocks.get(symbol)
                if symbol in position_symbols:
                    signal["status"] = "LIVE_POSITION"
                elif market_phase != "NORMAL":
                    signal["status"] = "WAIT_SESSION"
                elif not cfg["enabled"]:
                    signal["status"] = "WAIT_MASTER"
                elif not cfg["indices"][symbol]["enabled"]:
                    signal["status"] = "WAIT_DISABLED"
                elif not auth_connected:
                    signal["status"] = "WAIT_BROKER"
                    signal["reason"] = "Zerodha authentication is unavailable"
                elif not market_feed_connected:
                    signal["status"] = "WAIT_BROKER"
                    signal["reason"] = "Zerodha market feed is unavailable"
                elif signal.get("decision") not in ("BUY CE", "BUY PE"):
                    signal["status"] = "WAIT_SIGNAL"
                elif budget_reason:
                    signal.update(status="ENTRY_BLOCKED", reason=budget_reason)
                elif attempt_block and attempt_block[0] == signal.get("setup_key"):
                    signal.update(status="ENTRY_BLOCKED", reason=attempt_block[1])
                elif not same_setup or ai_result.get("state") == "PENDING":
                    signal["status"] = "VALIDATING"
                elif ai_result.get("state") == "ML_BLOCKED":
                    signal["status"] = "ML_BLOCKED"
                    signal["reason"] = ai_result.get("reason")
                elif ai_result.get("state") in ("REJECTED", "AI_UNAVAILABLE"):
                    signal["status"] = ai_result["state"]
                    signal["reason"] = ai_result.get("reason") or signal.get("reason")
                elif ai_result.get("state") == "APPROVED":
                    slot_reason = self.quantumedge_slot_reason(symbol)
                    if slot_reason:
                        signal.update(status="ENTRY_BLOCKED", reason=slot_reason)
                    else:
                        signal["status"] = ("AI_APPROVED" if self.state["armed_day"] == day(now)
                                            else "WAIT_ARMING")
                        if signal["status"] == "WAIT_ARMING":
                            signal["reason"] = cfg.get("error") or "Broker preflight and session arming pending"
            trades = [copy.deepcopy(trade) for trade in self.state["trades"]
                      if trade.get("owner") == "QUANTUMEDGE" and day(trade["entry_at"]) == day(now)]
            entries = [entry for entry in self.state["daily_entries"]
                       if entry.get("owner") == "QUANTUMEDGE" and day(entry["at"]) == day(now)]
            return {
                "generated_at": now, "ready": self.ready, "enabled": cfg["enabled"],
                "armed": self.state["armed_day"] == day(now) and not self.state["killed"],
                "indices": copy.deepcopy(cfg["indices"]),
                "signals": signals,                 "ai": {**self.quantumedge.status(), "enabled": cfg["enabled"]},
                "active": active,
                "positions": [position for position in positions if int(position.get("filled") or 0)
                              > int(position.get("exited") or 0)],
                "trades": trades, "daily_trades": len(entries),
                "daily_pnl": round(sum(trade["net_pnl"] for trade in trades), 2),
                "daily_loss_limit": self.state["quantumedge"]["daily_loss_limit"], "max_trades": 5,
                "zerodha_connected": zerodha_connected,
                "zerodha_authenticated": auth_connected,
                "market_feed_connected": market_feed_connected,
                "zerodha_state": auth_state_manager.current_state.value,
                "market_phase": market_phase,
                "market_detail": market_detail,
                "entry_window": market_phase == "NORMAL",
                "deployment_mode": "switch-controlled",
                "local_live_allowed": True,
                "error": cfg.get("error"),
            }

    def set_quantumedge_index(self, symbol, enabled, lots, risk_per_lot):
        with self.lock:
            if symbol not in SYMBOLS or type(enabled) is not bool:
                raise LiveBlocked("Invalid QuantumEdge index control")
            if type(lots) is not int or not 1 <= lots <= 5:
                raise LiveBlocked("QuantumEdge lots must be 1 through 5")
            if (isinstance(risk_per_lot, bool) or not isinstance(risk_per_lot, (int, float))
                    or not math.isfinite(risk_per_lot) or not 0 < risk_per_lot <= 10_000_000):
                raise LiveBlocked("QuantumEdge risk per trade must be a positive amount up to INR 10000000")
            if self.state["quantumedge"]["enabled"] or self.state.get("active"):
                raise LiveBlocked("Turn QuantumEdge OFF and wait for any active trade before changing risk")
            self.state["quantumedge"]["indices"][symbol] = {
                "enabled": enabled, "lots": lots, "risk_per_lot": risk_per_lot,
            }
            self.save("QUANTUMEDGE_INDEX_CONFIG", symbol=symbol, enabled=enabled, lots=lots,
                      risk_per_lot=risk_per_lot)
            return self.quantumedge_status()

    def set_quantumedge_limits(self, symbol, risk_per_lot, daily_loss_limit):
        with self.lock:
            if symbol not in SYMBOLS:
                raise LiveBlocked("Invalid QuantumEdge index")
            if (isinstance(risk_per_lot, bool) or not isinstance(risk_per_lot, (int, float))
                    or not math.isfinite(risk_per_lot)
                    or isinstance(daily_loss_limit, bool) or not isinstance(daily_loss_limit, (int, float))
                    or not math.isfinite(daily_loss_limit)
                    or not 0 < risk_per_lot <= 10_000_000
                    or not 0 < daily_loss_limit <= 10_000_000):
                raise LiveBlocked("QuantumEdge limits must be positive amounts up to INR 10000000")
            if self.state["quantumedge"]["enabled"] or self.quantumedge_positions():
                raise LiveBlocked("Turn QuantumEdge OFF and close owned positions before changing limits")
            self.state["quantumedge"]["indices"][symbol]["risk_per_lot"] = risk_per_lot
            self.state["quantumedge"]["daily_loss_limit"] = daily_loss_limit
            self.save("QUANTUMEDGE_LIMITS_CONFIG", symbol=symbol, risk_per_lot=risk_per_lot,
                      daily_loss_limit=daily_loss_limit)
            return self.quantumedge_status()

    def set_quantumedge_approval(self, enabled):
        with self.lock:
            if type(enabled) is not bool:
                raise LiveBlocked("QuantumEdge master approval must be boolean")
            if not self.ready:
                raise LiveBlocked("QuantumEdge live journal unavailable")
            if enabled:
                if self.state["killed"] or self.state.get("flatten_pending"):
                    raise LiveBlocked("Resolve emergency stop before enabling QuantumEdge")
            self.state["quantumedge"]["enabled"] = enabled
            self.state["quantumedge"]["error"] = None
            self.quantumedge_entry_blocks.clear()
            self.proposals = {key: value for key, value in self.proposals.items()
                              if value.get("owner") != "QUANTUMEDGE"}
            self.save("QUANTUMEDGE_APPROVAL_ON" if enabled else "QUANTUMEDGE_APPROVAL_OFF")
            return self.quantumedge_status()

    def request_quantumedge_exit(self, trade_id):
        with self.lock:
            active = self.find_active_trade(trade_id)
            if (not active or active.get("owner") != "QUANTUMEDGE"
                    or active.get("id") != trade_id):
                raise LiveBlocked("The selected QuantumEdge trade is no longer active")
            self.request_exit(trade_id)
            return self.quantumedge_status()

    def quantumedge_activate(self, now):
        if self.state["armed_day"] == day(now) and not self.state["killed"]:
            return True
        if (self.state["killed"] or self.state.get("flatten_pending") or self.state.get("active")
                or not entry_window(now) or now < self.quantumedge_next_activation):
            return False
        try:
            self.preflight()
            self.arm()
        except LiveBlocked as exc:
            reason = str(exc)
            self.quantumedge_next_activation = now + ACTIVATION_RETRY_SECONDS
            if reason != self.state["quantumedge"].get("error"):
                self.state["quantumedge"]["error"] = reason
                self.save("QUANTUMEDGE_WAITING", reason=reason[:500])
            return False
        self.quantumedge_next_activation = 0.0
        self.state["quantumedge"]["error"] = None
        return True

    def automated_quantumedge_entry(self):
        with self.lock:
            now = time.time()
            if not self.state["quantumedge"]["enabled"] or not entry_window(now):
                return
            active = self.state.get("active")
            if (active and active.get("owner") != "QUANTUMEDGE") or self.state.get(
                    "flatten_pending") or self.state["killed"]:
                return
            active_symbols = {position["symbol"] for position in self.quantumedge_positions()}
            if len(active_symbols) >= len(SYMBOLS):
                return
            busy = self.book(self.broker())["busy"]
            qualified = []
            for symbol in SYMBOLS:
                if (symbol in active_symbols or not self.state["quantumedge"]["indices"][symbol]["enabled"]):
                    continue
                candidate = self.quantumedge_candidate(symbol, busy)
                if candidate.get("decision") in ("BUY CE", "BUY PE") and not (
                    self.quantumedge_loss_budget_reason(candidate["risk"])
                ):
                    qualified.append(candidate)
            approved = {item["setup_key"]: item for item in self.quantumedge.approved_candidates(now)}
            candidates = {**{item["setup_key"]: item for item in qualified}, **approved}
            activated = False
            for candidate in sorted(
                    candidates.values(),
                    key=lambda item: (item["signal_at"], item["entry"]["reward_risk"], -item["risk"]),
                    reverse=True):
                if candidate["setup_key"] not in approved:
                    if not entry_window(time.time()):
                        return
                    review = self.measured("quantumedge.review", lambda: self.quantumedge.review(candidate))
                    if not review.get("approved"):
                        continue
                    candidate = {**candidate, "ml": review["ml"]}
                if not entry_window(time.time()):
                    return
                if not activated:
                    if not self.quantumedge_activate(time.time()):
                        return
                    activated = True
                self.config_guard()
                try:
                    reason = self.quantumedge_loss_budget_reason(candidate["risk"])
                    if reason:
                        raise EntrySkipped(reason)
                    proposal = self.quantumedge_proposal_for_approval(candidate, busy)
                    self.measured("quantumedge.confirm", lambda: self.confirm(proposal["id"]))
                except LiveBlocked as exc:
                    symbol = candidate["symbol"]
                    block = (candidate["setup_key"], str(exc))
                    if self.quantumedge_entry_blocks.get(symbol) != block:
                        self.quantumedge_entry_blocks[symbol] = block
                        self.save("QUANTUMEDGE_ENTRY_BLOCKED", symbol=symbol, setup_key=block[0], reason=block[1])
                    continue
                self.quantumedge_entry_blocks.pop(candidate["symbol"], None)
                self.quantumedge.consume_approved(candidate["setup_key"])
                active_symbols.add(candidate["symbol"])
                if len(active_symbols) >= len(SYMBOLS):
                    return
            if not activated:
                self.quantumedge_activate(time.time())

    def scan_quantumedge(self):
        try:
            self.automated_quantumedge_entry()
        except Exception as exc:  # noqa: BLE001 - independent fail-safe
            reason = f"{type(exc).__name__}: {exc}"
            with self.lock:
                self.state["quantumedge"]["enabled"] = False
                self.state["quantumedge"]["error"] = reason
                self.proposals = {key: value for key, value in self.proposals.items()
                                  if value.get("owner") != "QUANTUMEDGE"}
                self.save("QUANTUMEDGE_SCAN_BLOCKED", reason=reason[:500])
            logger.exception("QuantumEdge entry scan disarmed")

    def expiryedge_ai_enabled(self):
        return bool(self.state.get("expiryedge_ai", {}).get("enabled"))

    def set_expiryedge_ai_enabled(self, enabled, symbol=None):
        with self.lock:
            if type(enabled) is not bool:
                raise LiveBlocked("ExpiryEdge AI approval must be an explicit boolean")
            if not self.ready:
                raise LiveBlocked("Live journal unavailable; ExpiryEdge AI approval was not changed")
            if enabled:
                self.config_guard()
                if not getattr(self.settings(), "expiryedge_ai_live_enabled", False):
                    raise LiveBlocked("ExpiryEdge AI live execution is disabled by LIVE_TRADE_ENABLED")
                if self.state["killed"] or self.state.get("flatten_pending"):
                    raise LiveBlocked("Emergency stop is active; operator review is required before enabling ExpiryEdge AI")
                schedules = get_expiryedge_config()["schedules"]
                if any(not schedules[index]["weekday"] for index in SYMBOLS):
                    raise LiveBlocked("Save an expiry weekday for NIFTY, BANKNIFTY, and SENSEX before enabling")
            self.state["expiryedge_ai"]["enabled"] = enabled
            self.state["expiryedge_ai"]["error"] = None
            self.state["expiryedge_ai"]["waiting"] = None
            self.proposals = {key: value for key, value in self.proposals.items()
                              if value.get("owner") != "EXPIRYEDGE_AI"}
            self.save("EXPIRYEDGE_AI_ON" if enabled else "EXPIRYEDGE_AI_OFF")
            if enabled:
                self.expiryedge_ai_failures = 0
                self.expiryedge_ai_next_activation = 0.0
                now = time.time()
                if entry_window(now) and not self.state["active"]:
                    self.expiryedge_ai_activate(now)
            self.wake()
            return self.expiryedge_ai_status(symbol)

    def expiryedge_ai_note(self, reason):
        owner_state = self.state["expiryedge_ai"]
        if reason == owner_state.get("waiting"):
            return
        owner_state["waiting"] = reason
        if self.ready:
            self.save("EXPIRYEDGE_AI_WAITING", reason=reason[:500] if reason else None)

    def expiryedge_ai_activate(self, now):
        if self.state["armed_day"] == day(now) and not self.state["killed"]:
            return True
        if (self.state["killed"] or self.state.get("flatten_pending") or self.state["active"] or
                not entry_window(now) or now < self.expiryedge_ai_next_activation):
            return False
        try:
            self.preflight()
            self.arm()
            self.expiryedge_ai_note(None)
            return True
        except LiveBlocked as exc:
            reason = str(exc)
        except Exception as exc:
            logger.exception("ExpiryEdge AI broker preflight failed; retrying in %ss", ACTIVATION_RETRY_SECONDS)
            reason = f"Broker preflight failed ({type(exc).__name__}: {exc})"
        self.expiryedge_ai_next_activation = now + ACTIVATION_RETRY_SECONDS
        self.expiryedge_ai_note(f"Arming retry in {ACTIVATION_RETRY_SECONDS}s: {reason}")
        return False

    def expiryedge_ai_evaluate(self, symbol, now):
        schedules = get_expiryedge_config()["schedules"]
        weekday = schedules[symbol]["weekday"]
        if not weekday:
            raise EntrySkipped(f"Save the {symbol} expiry weekday before live evaluation")
        now_dt = datetime.fromtimestamp(now, IST)
        if weekday != now_dt.strftime("%A"):
            raise EntrySkipped(f"Waiting for the configured {weekday} expiry weekday")

        market = self.service()
        with market.lock, market.health_lock:
            engine = market.engine
            future = engine.future.get(symbol)
            spot = engine.spot.get(symbol)
            if (not market.started or market.failed.is_set() or market.feed_connected is not True or
                    engine.killed or future is None or spot is None or
                    not engine.fresh(future, now) or not engine.fresh(spot, now) or
                    any(gap["symbol"] == symbol for gap in market.gaps.values())):
                raise EntrySkipped(f"{symbol} futures/spot feed is not fresh and healthy")
            contracts = [
                contract for contract in engine.contracts.values()
                if contract.symbol == symbol and contract.side in ("CE", "PE") and contract.expiry >= day(now)
            ]
            if not contracts:
                raise EntrySkipped(f"No current Zerodha option contracts are subscribed for {symbol}")
            nearest_expiry = min(contract.expiry for contract in contracts)
            if nearest_expiry != day(now):
                raise EntrySkipped(f"Today is not the nearest listed {symbol} option expiry")
            bars = list(engine.book.closed.get(("future", future.token, 60), ()))
        signal = evaluate_opening_range(symbol, bars, now)
        if not signal["ready"]:
            raise EntrySkipped(signal["reason"])
        return {**signal, "option_expiry": nearest_expiry}

    def expiryedge_ai_loss_budget_reason(self, risk):
        today = day(time.time())
        trades = [trade for trade in self.state["trades"]
                  if trade.get("owner") == "EXPIRYEDGE_AI" and day(trade["entry_at"]) == today]
        pnl = sum(trade["net_pnl"] for trade in trades)
        if pnl <= -EXPIRYEDGE_AI_DAILY_LOSS_CAP:
            return f"ExpiryEdge AI daily loss limit reached (INR {EXPIRYEDGE_AI_DAILY_LOSS_CAP:,.0f})"
        if pnl - risk < -EXPIRYEDGE_AI_DAILY_LOSS_CAP:
            return "Planned stop risk would breach the ExpiryEdge AI INR 3,000 daily loss limit"
        return None

    def expiryedge_ai_entries(self, now):
        return sum(1 for entry in self.state["daily_entries"]
                   if entry.get("owner") == "EXPIRYEDGE_AI" and day(entry["at"]) == day(now))

    def expiryedge_ai_proposal(self, symbol, busy=None):
        with self.lock:
            if not self.expiryedge_ai_enabled():
                raise LiveBlocked("ExpiryEdge AI live approval is OFF")
            if not getattr(self.settings(), "expiryedge_ai_live_enabled", False):
                raise LiveBlocked("ExpiryEdge AI live execution is disabled by LIVE_TRADE_ENABLED")
            now = time.time()
            if self.state["killed"] or self.state.get("flatten_pending"):
                raise LiveBlocked("Emergency stop is active")
            if self.state["armed_day"] != day(now):
                raise LiveBlocked("ExpiryEdge AI live session is not armed")
            if self.state["active"]:
                raise EntrySkipped("The account-wide automated trade slot is occupied")
            if not entry_window(now):
                raise EntrySkipped("ExpiryEdge AI entries are allowed only from 09:20 until 15:15 IST")
            if self.expiryedge_ai_entries(now) >= EXPIRYEDGE_AI_MAX_TRADES:
                raise EntrySkipped("ExpiryEdge AI daily trade limit reached (1)")

            signal = self.expiryedge_ai_evaluate(symbol, now)
            if signal["setup_key"] in self.state["used"]:
                raise EntrySkipped("This ExpiryEdge AI candle was already submitted")
            if busy is None:
                busy = self.book(self.broker())["busy"]

            market = self.service()
            with market.lock:
                engine = market.engine
                spot = engine.spot.get(symbol)
                if not engine.fresh(spot, now):
                    raise EntrySkipped("Underlying spot price became stale during option selection")
                candidates = []
                for contract in engine.contracts.values():
                    if (contract.symbol != symbol or contract.side != signal["side"] or
                            contract.expiry != signal["option_expiry"] or contract.token in busy):
                        continue
                    quote = engine.options.get(contract.token)
                    if (not engine.fresh(quote, now) or not 0 < quote.bid <= quote.ask or
                            quote.ask_quantity < contract.lot_size or quote.volume <= 0):
                        continue
                    spread = quote.ask - quote.bid
                    if spread / quote.ask > engine.policy.spread_fraction:
                        continue
                    candidates.append((abs(contract.strike - spot.price), spread, contract, quote))
                if not candidates:
                    raise EntrySkipped("No fresh, liquid Zerodha ATM option is available for this expiry")
                _, _, contract, quote = min(candidates, key=lambda item: item[:2])
            limit = round_tick(quote.ask, contract.tick_size, up=True)
            proposal_signal = {
                **signal,
                "source": "expiryedge_ai",
                "decision": f"BUY {signal['side']}",
                "strategy": "expiryedge_ai_orb_vwap",
                "contract": asdict(contract),
                "entry": {
                    "low": round_tick(quote.bid, contract.tick_size),
                    "high": limit,
                    "maximum": limit,
                    "quantity": contract.lot_size,
                },
            }
            entry, risk = self.entry_levels(symbol, proposal_signal)
            self.proposals = {key: value for key, value in self.proposals.items() if value["expires_at"] > now}
            result = {
                "id": uuid4().hex,
                "owner": "EXPIRYEDGE_AI",
                "symbol": symbol,
                "contract": proposal_signal["contract"],
                "strategy": proposal_signal["strategy"],
                "entry": entry,
                "risk": round(risk, 2),
                "signal_at": signal["signal_at"],
                "expires_at": now + 15,
                "setup_key": signal["setup_key"],
                "execution_context": {
                    "strategy_name": "ExpiryEdge AI ORB/VWAP",
                    "entry_engine": "ExpiryEdge AI standalone opening-range breakout",
                    "reason": signal["reason"],
                    "supporting_engines": [],
                    "confidence": None,
                    "underlying_stop": signal["underlying_stop"],
                    "captured_at": now,
                },
            }
            self.proposals[result["id"]] = copy.deepcopy(result)
            return result

    def automated_expiryedge_ai_entry(self):
        with self.lock:
            now = time.time()
            if (not self.ready or not self.expiryedge_ai_enabled() or
                    now - self.expiryedge_ai_scanned_at < EXPIRYEDGE_SCAN_SECONDS):
                return
            self.expiryedge_ai_scanned_at = now
            if (self.state["killed"] or self.state.get("flatten_pending") or self.state["active"] or
                    not entry_window(now)):
                return
            if not self.expiryedge_ai_activate(now):
                return
            reason = self.expiryedge_account_reason(now)
            if reason:
                self.expiryedge_ai_note(reason)
                return
            if self.expiryedge_ai_entries(now) >= EXPIRYEDGE_AI_MAX_TRADES:
                self.expiryedge_ai_note("ExpiryEdge AI daily trade limit reached (1)")
                return

            candidates = []
            skipped = []
            for symbol in SYMBOLS:
                try:
                    signal = self.expiryedge_ai_evaluate(symbol, now)
                    distance = (
                        signal["last_close"] - signal["opening_range_high"]
                        if signal["side"] == "CE"
                        else signal["opening_range_low"] - signal["last_close"]
                    )
                    candidates.append((distance / signal["atr"], symbol, signal["setup_key"]))
                except EntrySkipped as exc:
                    skipped.append(f"{symbol}: {exc}")
            if not candidates:
                self.expiryedge_ai_note("; ".join(skipped) or "Waiting for a qualified expiry-day setup")
                return

            busy = self.book(self.broker())["busy"]
            for _, symbol, setup_key in sorted(candidates, reverse=True):
                try:
                    proposal = self.expiryedge_ai_proposal(symbol, busy)
                    if proposal["setup_key"] != setup_key:
                        self.proposals.pop(proposal["id"], None)
                        raise EntrySkipped("Signal changed during live Zerodha option checks")
                    self.confirm(proposal["id"])
                    self.expiryedge_ai_note("Order intent submitted; waiting for Zerodha fill confirmation")
                    return
                except EntrySkipped as exc:
                    skipped.append(f"{symbol}: {exc}")
            self.expiryedge_ai_note("; ".join(skipped) or "No live order qualified after final broker checks")

    def scan_expiryedge_ai(self):
        try:
            self.automated_expiryedge_ai_entry()
            self.expiryedge_ai_failures = 0
        except LiveBlocked as exc:
            with self.lock:
                self.expiryedge_ai_note(f"Entries paused: {exc}")
        except Exception as exc:
            reason = f"{type(exc).__name__}: {exc}"
            logger.exception("ExpiryEdge AI entry scan failed")
            with self.lock:
                self.expiryedge_ai_failures += 1
                if self.expiryedge_ai_failures < EXPIRYEDGE_MAX_FAILURES:
                    self.expiryedge_ai_note(f"Scan retry after error: {reason}")
                    return
                self.state["expiryedge_ai"]["enabled"] = False
                self.state["expiryedge_ai"]["error"] = reason
                self.proposals = {key: value for key, value in self.proposals.items()
                                  if value.get("owner") != "EXPIRYEDGE_AI"}
                if self.ready:
                    self.save("EXPIRYEDGE_AI_SCAN_BLOCKED", reason=reason[:500])

    def expiryedge_ai_active(self):
        active = self.state.get("active")
        if not active or active.get("owner") != "EXPIRYEDGE_AI":
            return None
        result = copy.deepcopy(active)
        market = self.service()
        with market.lock:
            tick = market.engine.options.get(active["contract"]["token"])
            fresh = market.engine.fresh(tick, time.time())
            ltp = tick.price if tick is not None and fresh else None
        open_quantity = max(0, active.get("filled", 0) - active.get("exited", 0))
        result["ltp"] = ltp
        result["unrealized"] = (round((ltp - active["entry_price"]) * open_quantity, 2)
                                if ltp is not None and open_quantity and active.get("entry_price") else None)
        return result

    def expiryedge_ai_status(self, symbol=None):
        with self.lock:
            now = time.time()
            state = self.state["expiryedge_ai"]
            cfg = self.settings()
            today = day(now)
            trades = [trade for trade in self.state["trades"]
                      if trade.get("owner") == "EXPIRYEDGE_AI" and day(trade["entry_at"]) == today]
            entries = self.expiryedge_ai_entries(now)
            blocks = []
            try:
                self.config_guard()
            except LiveBlocked as exc:
                blocks.append(str(exc))
            schedules = get_expiryedge_config()["schedules"]
            if any(not schedules[index]["weekday"] for index in SYMBOLS):
                blocks.append("Save an expiry weekday for NIFTY, BANKNIFTY, and SENSEX")
            if self.state["killed"] or self.state.get("flatten_pending"):
                blocks.append("Emergency stop is active")
            if not getattr(cfg, "expiryedge_ai_live_enabled", False):
                blocks.append("ExpiryEdge AI live execution is disabled by LIVE_TRADE_ENABLED")
            active = self.state.get("active")
            if active and active.get("owner") != "EXPIRYEDGE_AI":
                blocks.append(f"Shared automated trade slot is occupied by {OWNER_LABELS.get(active.get('owner'), 'another strategy')}")
            reason = (state.get("error") or state.get("waiting") or
                      ("Manual mode: signals only; no orders" if not state["enabled"] else
                       "Standing ON; waiting for a qualified expiry-day setup"))
            return {
                "enabled": bool(state["enabled"] and
                                getattr(cfg, "expiryedge_ai_live_enabled", False)),
                "live_enabled": bool(cfg.aqte_live_enabled and
                                     getattr(cfg, "expiryedge_ai_live_enabled", False)),
                "can_enable": not blocks,
                "block_reasons": blocks,
                "armed": self.state["armed_day"] == today and not self.state["killed"],
                "entry_window": entry_window(now),
                "killed": bool(self.state["killed"]),
                "reason": reason,
                "error": state.get("error"),
                "active": self.expiryedge_ai_active(),
                "trades_today": len(trades),
                "entries_today": entries,
                "daily_pnl": round(sum(trade["net_pnl"] for trade in trades), 2),
                "daily_loss_limit": EXPIRYEDGE_AI_DAILY_LOSS_CAP,
                "max_trades": EXPIRYEDGE_AI_MAX_TRADES,
                "risk_per_trade": EXPIRYEDGE_AI_RISK_CAP,
                "symbol": symbol if symbol in SYMBOLS else SYMBOLS[0],
            }

    # ---- 6 Algo Desk: six independent algos on this audited execution lane (tags XEA…E/S) ----

    def expiryedge_enabled(self):
        return any(self.state.get("expiryedge", {}).get("algos", {}).values())

    def expiryedge_off(self, reason=None):
        """Every algo OFF; an open 6 Algo Desk trade stays protected and is still exited by the monitor."""
        self.state.setdefault("expiryedge", {})["algos"] = {key: False for key in EXPIRYEDGE_ALGOS}
        if reason:
            self.expiryedge_error = reason
        self.expiryedge_waiting = None
        self.proposals = {key: value for key, value in self.proposals.items() if value.get("owner") != "EXPIRYEDGE"}

    def owner_proposal(self, owner, proposal, busy):
        if owner == "QUANTEDGE":
            return self.quantedge_proposal(proposal["symbol"], busy)
        if owner == "QUANTUMEDGE":
            return self.quantumedge_proposal(proposal["symbol"], busy)
        if owner == "EXPIRYEDGE":
            return self.expiryedge_proposal(proposal["symbol"], proposal["algo"], busy)
        if owner == "EXPIRYEDGE_AI":
            return self.expiryedge_ai_proposal(proposal["symbol"], busy)
        return self.proposal(proposal["symbol"], busy)

    def expiryedge_entries(self, algo, now):
        return sum(1 for entry in self.state["daily_entries"] if entry.get("owner") == "EXPIRYEDGE" and
                   entry.get("algo") == algo and day(entry["at"]) == day(now))

    def expiryedge_account_reason(self, now):
        """Account-wide limits shared with AQTE; checked before any broker call so a full day just idles."""
        cfg = self.settings()
        trades = [trade for trade in self.state["trades"] if day(trade["entry_at"]) == day(now)]
        if len(trades) >= cfg.aqte_live_max_trades:
            return f"Account daily live trade limit reached ({cfg.aqte_live_max_trades})"
        losses = 0
        for trade in reversed(trades):
            if trade["net_pnl"] >= 0:
                break
            losses += 1
        if losses >= cfg.aqte_live_max_losses:
            return f"Consecutive live loss limit reached ({cfg.aqte_live_max_losses})"
        if sum(trade["net_pnl"] for trade in trades) <= -cfg.aqte_live_daily_loss:
            return f"Account daily live loss limit reached (INR {cfg.aqte_live_daily_loss:,.0f})"
        return None

    def expiryedge_loss_budget_reason(self, risk):
        today = day(time.time())
        pnl = sum(trade["net_pnl"] for trade in self.state["trades"] if day(trade["entry_at"]) == today)
        if risk > self.settings().aqte_live_daily_loss + pnl:
            return "Planned stop risk exceeds the remaining account daily live loss budget"
        return None

    def expiryedge_note(self, reason):
        """Waiting reasons are journaled only when they change, so a quiet retry loop stays quiet."""
        if reason == self.expiryedge_waiting:
            return
        self.expiryedge_waiting = reason
        if reason and self.ready:
            try:
                self.save("EXPIRYEDGE_WAITING", reason=reason[:500])
            except (sqlite3.Error, OSError, ValueError):
                logger.exception("Could not persist 6 Algo Desk waiting reason")

    def expiryedge_activate(self, now):
        """Standing ON shares AQTE's broker/IP preflight and session arm, retried each minute."""
        if self.state["armed_day"] == day(now) and not self.state["killed"]:
            return True
        if (self.state["killed"] or self.state.get("flatten_pending") or self.state["active"] or
                not entry_window(now) or now < self.next_activation):
            return False
        try:
            self.preflight()
            self.arm()
            self.expiryedge_note(None)
            return True
        except LiveBlocked as exc:
            reason = str(exc)
        except Exception as exc:
            logger.exception("6 Algo Desk broker preflight failed; retrying in %ss", ACTIVATION_RETRY_SECONDS)
            reason = f"Broker preflight failed ({type(exc).__name__}: {exc})"
        self.next_activation = now + ACTIVATION_RETRY_SECONDS
        self.expiryedge_note(f"Arming retry in {ACTIVATION_RETRY_SECONDS}s: {reason}")
        return False

    def set_expiryedge_algo(self, algo, enabled, symbol=None):
        with self.lock:
            if algo not in EXPIRYEDGE_ALGOS:
                raise LiveBlocked("Unknown 6 Algo Desk algo")
            if type(enabled) is not bool:
                raise LiveBlocked("6 Algo Desk approval must be an explicit boolean")
            if not self.ready:
                raise LiveBlocked("Live journal unavailable; 6 Algo Desk approval was not changed")
            if enabled:
                self.config_guard()
                if self.state["killed"] or self.state.get("flatten_pending"):
                    raise LiveBlocked("Emergency stop is latched; operator review is required before enabling 6 Algo Desk")
            self.state["expiryedge"]["algos"][algo] = enabled
            self.proposals = {key: value for key, value in self.proposals.items()
                              if not (value.get("owner") == "EXPIRYEDGE" and value.get("algo") == algo)}
            if enabled:
                self.expiryedge_error = None
                self.expiryedge_failures = 0
                self.expiryedge_hold_until = 0.0
            elif not self.expiryedge_enabled():
                self.expiryedge_waiting = None
            self.save("EXPIRYEDGE_ALGO_ON" if enabled else "EXPIRYEDGE_ALGO_OFF",
                      algo=algo, name=EXPIRYEDGE_NAMES[algo])
            now = time.time()
            if enabled and entry_window(now) and not self.state["active"]:
                self.next_activation = 0.0
                self.expiryedge_activate(now)
            self.wake()
            return self.expiryedge_status(symbol)

    def expiryedge_proposal(self, symbol, algo, busy=None):
        with self.lock:
            self.config_guard()
            name = EXPIRYEDGE_NAMES.get(algo, algo)
            if algo not in EXPIRYEDGE_ALGOS or not self.state["expiryedge"]["algos"].get(algo):
                raise LiveBlocked(f"6 Algo Desk {name} is OFF")
            now = time.time()
            if self.state["armed_day"] != day(now) or self.state["killed"]:
                raise LiveBlocked("The shared live session is not armed; broker preflight is required first")
            if self.state["active"]:
                raise EntrySkipped("The shared execution manager already has an active trade")
            if self.expiryedge_entries(algo, now) >= EXPIRYEDGE_PER_ALGO_TRADES:
                raise EntrySkipped(f"{name} daily trade limit reached ({EXPIRYEDGE_PER_ALGO_TRADES})")
            if busy is None:
                busy = self.book(self.broker())["busy"]
            signal = self.expiryedge.candidate(self.service(), symbol, algo, now, busy, self.costs,
                                               self.settings().aqte_live_risk_per_trade)
            if signal.get("decision") not in ("BUY CE", "BUY PE") or not signal.get("entry"):
                raise EntrySkipped(signal.get("reason") or f"No qualified {name} signal")
            if signal["setup_key"] in self.state["used"]:
                raise EntrySkipped(f"This {name} candle was already submitted")
            self.proposals = {key: value for key, value in self.proposals.items() if value["expires_at"] > now}
            result = {
                "id": uuid4().hex,
                "owner": "EXPIRYEDGE",
                "algo": algo,
                "symbol": symbol,
                "contract": signal["contract"],
                "strategy": f"expiryedge_{algo}",
                "entry": signal["entry"],
                "risk": signal["risk"],
                "signal_at": signal["signal_at"],
                "expires_at": now + 15,
                "setup_key": signal["setup_key"],
                "execution_context": {
                    "strategy_name": name,
                    "entry_engine": f"6 Algo Desk · {name}",
                    "reason": signal["reason"],
                    "supporting_engines": [],
                    "confidence": None,
                    "rules": [{"label": item["label"], "passed": item["passed"], "value": item.get("value")}
                              for item in signal.get("rules", [])],
                    "delta": signal.get("delta"),
                    "delta_source": signal.get("delta_source"),
                    "captured_at": now,
                },
            }
            self.proposals[result["id"]] = copy.deepcopy(result)
            return result

    def record_expiryedge_opportunity(self, candidate, state, reason):
        key = candidate["setup_key"]
        previous = self.opportunities.get(key)
        now = time.time()
        if previous and previous.get("state") == state and (
            previous.get("reason") == reason or now - previous.get("at", 0) < 30
        ):
            return
        active = self.state.get("active") or {}
        record = {
            "key": key,
            "owner": "EXPIRYEDGE",
            "algo": candidate["algo"],
            "symbol": candidate["symbol"],
            "style": "expiryedge",
            "strategy": f"expiryedge_{candidate['algo']}",
            "decision": candidate.get("decision"),
            "state": state,
            "reason": reason,
            "at": now,
            "first_at": previous["first_at"] if previous else now,
            "signal_at": candidate.get("signal_at"),
            "score": None,
            "reward_risk": (candidate.get("entry") or {}).get("reward_risk"),
            "expected_value": None,
            "expected_value_reason": "No validated/calibrated probability model",
            "broker_order_id": active.get("entry_id") if active.get("setup_key") == key else None,
        }
        self.save("OPPORTUNITY", record=record)
        self.opportunities[key] = record
        self.metrics.increment(f"expiryedge.opportunities.{state.lower()}")

    def automated_expiryedge_entry(self):
        with self.lock:
            now = time.time()
            if (not self.ready or not self.expiryedge_enabled() or now < self.expiryedge_hold_until or
                    now - self.expiryedge_scanned_at < EXPIRYEDGE_SCAN_SECONDS):
                return
            self.expiryedge_scanned_at = now
            self.expiryedge_skip_until = {key: until for key, until in self.expiryedge_skip_until.items() if until > now}
            if self.state["killed"] or self.state.get("flatten_pending") or self.state["active"] or not entry_window(now):
                return
            if not self.expiryedge_activate(now):
                return
            reason = self.expiryedge_account_reason(now)
            if reason:
                self.expiryedge_note(reason)
                return
            self.expiryedge_note(None)
            market = self.service()
            enabled = [key for key in EXPIRYEDGE_ALGOS if self.state["expiryedge"]["algos"].get(key)]
            qualified, present = [], set()
            for symbol in SYMBOLS:
                evaluation = self.expiryedge.evaluate(market, symbol, now)
                for algo in enabled:
                    result = evaluation["algos"][algo]
                    if result["decision"] not in ("BUY CE", "BUY PE"):
                        continue
                    key = expiryedge_setup_key(algo, symbol, result)
                    present.add(key)
                    candidate = {**result, "algo": algo, "symbol": symbol, "setup_key": key,
                                 "signal_at": result["trigger_at"] + result["trigger_seconds"]}
                    if key in self.state["used"] or now < self.expiryedge_skip_until.get(key, 0):
                        continue
                    if self.expiryedge_entries(algo, now) >= EXPIRYEDGE_PER_ALGO_TRADES:
                        self.record_expiryedge_opportunity(
                            candidate, "MISSED",
                            f"{EXPIRYEDGE_NAMES[algo]} daily trade limit reached ({EXPIRYEDGE_PER_ALGO_TRADES})")
                        continue
                    qualified.append(((candidate["signal_at"], result["passed"]), symbol, algo, candidate))
            for key, previous in list(self.opportunities.items()):
                if previous.get("owner") == "EXPIRYEDGE" and key not in present and previous.get("state") in (
                    "REJECTED", "MISSED"
                ):
                    record = {**previous, "state": "EXPIRED", "at": now,
                              "reason": f"Signal is no longer fresh; last decision: {previous['reason']}"}
                    self.save("OPPORTUNITY", record=record)
                    self.opportunities[key] = record
            if not qualified:
                return
            # One broker read per qualified scan; confirm() re-reads Kite before any order.
            busy = self.book(self.broker())["busy"]
            for _, symbol, algo, candidate in sorted(qualified, key=lambda item: item[0], reverse=True):
                key = candidate["setup_key"]
                try:
                    proposal = self.expiryedge_proposal(symbol, algo, busy)
                    if proposal["setup_key"] != key:
                        self.proposals.pop(proposal["id"], None)
                        raise EntrySkipped("Signal changed during live option checks")
                    self.confirm(proposal["id"])
                except EntrySkipped as exc:
                    self.expiryedge_skip_until[key] = time.time() + ENTRY_RETRY_SECONDS
                    self.record_expiryedge_opportunity(candidate, "REJECTED", str(exc))
                    continue
                except LiveBlocked as exc:
                    self.record_expiryedge_opportunity(candidate, "REJECTED", str(exc))
                    raise
                self.record_expiryedge_opportunity(
                    candidate, "ACCEPTED", "Entry intent persisted; broker fills are reconciled separately")
                return

    def scan_expiryedge(self):
        try:
            self.automated_expiryedge_entry()
            self.expiryedge_failures = 0
        except LiveBlocked as exc:
            # Guard refusals (IP, account, untracked exposure) hold entries and retry; they never place orders.
            with self.lock:
                self.expiryedge_hold_until = time.time() + ACTIVATION_RETRY_SECONDS
                self.expiryedge_note(f"Entries paused {ACTIVATION_RETRY_SECONDS}s: {exc}")
        except Exception as exc:
            reason = f"{type(exc).__name__}: {exc}"
            logger.exception("6 Algo Desk entry scan failed")
            with self.lock:
                self.expiryedge_failures += 1
                if self.expiryedge_failures < EXPIRYEDGE_MAX_FAILURES:
                    self.expiryedge_hold_until = time.time() + ENTRY_RETRY_SECONDS
                    self.expiryedge_note(f"Scan retry after error: {reason}")
                    return
                self.expiryedge_off(reason)
                if self.ready:
                    try:
                        self.save("EXPIRYEDGE_SCAN_BLOCKED", reason=reason[:500])
                    except (sqlite3.Error, OSError, ValueError):
                        logger.exception("Could not persist 6 Algo Desk scan block")

    def expiryedge_reason(self, now):
        """Single operator-facing line explaining why entries are or are not being placed right now."""
        active = self.state.get("active")
        if not self.ready:
            return "Live journal unavailable; entries blocked"
        if self.state["killed"] or self.state.get("flatten_pending"):
            return "Emergency stop latched; every 6 Algo Desk algo is OFF"
        if self.expiryedge_error and not self.expiryedge_enabled():
            return f"Switched OFF after repeated scan errors: {self.expiryedge_error}"
        if active:
            owner = OWNER_LABELS.get(active.get("owner"), "AQTE")
            return f"Shared live trade slot is managing {owner}; enabled strategies wait for it to clear"
        if not self.expiryedge_enabled():
            return "Every algo is in Manual (TRADE OFF): live signals only, no orders"
        if not entry_window(now):
            return "Entries run 09:15-15:15 IST on trading days; standing ON re-arms automatically"
        if active:
            return "Managing the open 6 Algo Desk trade; one live trade at a time"
        return self.expiryedge_waiting or self.expiryedge_account_reason(now)

    def expiryedge_active(self):
        active = self.state.get("active")
        if not active or active.get("owner") != "EXPIRYEDGE":
            return None
        result = copy.deepcopy(active)
        market = self.service()
        try:
            with market.lock:
                tick = market.engine.options.get(active["contract"]["token"])
                fresh = market.engine.fresh(tick, time.time())
                ltp = tick.price if tick is not None and fresh else None
        except (AttributeError, KeyError, TypeError):
            ltp = None
        open_quantity = max(0, active.get("filled", 0) - active.get("exited", 0))
        result["ltp"] = ltp
        result["unrealized"] = (round((ltp - active["entry_price"]) * open_quantity, 2)
                                if ltp is not None and open_quantity and active.get("entry_price") else None)
        result["name"] = EXPIRYEDGE_NAMES.get(active.get("algo"), active.get("algo"))
        return result

    def expiryedge_status(self, symbol=None):
        with self.lock:
            now = time.time()
            symbol = symbol if symbol in SYMBOLS else SYMBOLS[0]
            cfg = self.settings()
            switches = self.state["expiryedge"]["algos"]
            market = self.service()
            evaluations = {}
            for name in SYMBOLS:
                try:
                    evaluations[name] = self.expiryedge.evaluate(market, name, now)
                except (ArithmeticError, AttributeError, KeyError, TypeError, ValueError) as exc:
                    reason = f"Signals unavailable ({type(exc).__name__})"
                    evaluations[name] = dict(symbol=name, ready=False, reason=reason, context={},
                                             algos={key: expiryedge_idle(key, reason) for key in EXPIRYEDGE_ALGOS})
            history = [trade for trade in self.state["trades"] if trade.get("owner") == "EXPIRYEDGE"]
            today = day(now)
            week = datetime.fromtimestamp(now, IST).isocalendar()[:2]
            algos = []
            for key, name, subtitle in EXPIRYEDGE_CATALOG:
                mine = [trade for trade in history if trade.get("algo") == key]
                entries = self.expiryedge_entries(key, now)
                algos.append(dict(
                    key=key, name=name, subtitle=subtitle, enabled=switches.get(key, False),
                    entries_today=entries, remaining_today=max(0, EXPIRYEDGE_PER_ALGO_TRADES - entries),
                    today=performance([trade for trade in mine if day(trade["entry_at"]) == today]),
                    week=performance([trade for trade in mine if datetime.fromtimestamp(
                        trade["entry_at"], IST).isocalendar()[:2] == week]),
                    summary={index: {field: evaluations[index]["algos"][key].get(field)
                                     for field in ("status", "decision", "side", "passed", "total", "fresh")}
                             for index in SYMBOLS},
                ))
            account_trades = [trade for trade in self.state["trades"] if day(trade["entry_at"]) == today]
            trades = sorted(history, key=lambda trade: trade.get("exit_at") or trade["entry_at"], reverse=True)[:25]
            fields = ("id", "algo", "symbol", "entry_price", "exit_price", "filled", "net_pnl", "entry_at",
                      "exit_at", "exit_reason", "exit_requested", "stop", "target", "initial_stop")
            trade_rows = []
            for trade in trades:
                context = trade.get("execution_context")
                entry_context = None
                if isinstance(context, dict):
                    rules = context.get("rules")
                    entry_context = {
                        "strategy_name": context.get("strategy_name"),
                        "reason": context.get("reason"),
                        "rules": [
                            {key: item.get(key) for key in ("label", "passed", "value")}
                            for item in rules if isinstance(item, dict)
                        ] if isinstance(rules, list) else [],
                    }
                trade_rows.append({
                    **{key: trade.get(key) for key in fields},
                    "trading_symbol": (trade.get("contract") or {}).get("trading_symbol"),
                    "side": (trade.get("contract") or {}).get("side"),
                    "entry_context": entry_context,
                })
            selected = evaluations[symbol]
            return {
                "generated_at": now,
                "ready": self.ready,
                "live_enabled": bool(cfg.aqte_live_enabled),
                "armed": self.state["armed_day"] == today and not self.state["killed"],
                "entry_window": entry_window(now),
                "killed": bool(self.state["killed"]),
                "flatten_pending": bool(self.state.get("flatten_pending")),
                "any_enabled": self.expiryedge_enabled(),
                "lane_owner": self.state["active"].get("owner") if self.state.get("active") else None,
                "reason": self.expiryedge_reason(now),
                "error": self.expiryedge_error,
                "symbol": symbol,
                "market": {name: {"ready": evaluations[name]["ready"], "reason": evaluations[name]["reason"],
                                  "context": evaluations[name]["context"]} for name in SYMBOLS},
                "signals": selected["algos"],
                "signals_by_symbol": {name: evaluations[name]["algos"] for name in SYMBOLS},
                "algos": algos,
                "active": self.expiryedge_active(),
                "trades": trade_rows,
                "opportunities": sorted((record for record in self.opportunities.values()
                                         if record.get("owner") == "EXPIRYEDGE"),
                                        key=lambda record: record["at"], reverse=True)[:25],
                "account": {
                    "trades_today": len(account_trades),
                    "net_pnl_today": round(sum(trade["net_pnl"] for trade in account_trades), 2),
                    "expiryedge_pnl_today": round(sum(trade["net_pnl"] for trade in history
                                                      if day(trade["entry_at"]) == today), 2),
                },
                "limits": {
                    "per_algo_max_trades": EXPIRYEDGE_PER_ALGO_TRADES,
                    "max_trades": cfg.aqte_live_max_trades,
                    "max_losses": cfg.aqte_live_max_losses,
                    "daily_loss": cfg.aqte_live_daily_loss,
                    "risk_per_trade": cfg.aqte_live_risk_per_trade,
                    "max_lots": 1,
                    "trail_start_r": EXPIRYEDGE_TRAIL_START_R,
                    "target_r": EXPIRYEDGE_TARGET_R,
                    "entry_window": "09:15-15:15 IST",
                },
            }

    def request_expiryedge_exit(self, trade_id, symbol=None):
        with self.lock:
            active = self.state.get("active")
            if not active or active.get("owner") != "EXPIRYEDGE" or active["id"] != trade_id:
                raise LiveBlocked("The selected 6 Algo Desk trade is no longer active")
            self.request_exit(trade_id)
            return self.expiryedge_status(symbol or active["symbol"])

    def request_expiryedge_ai_exit(self, trade_id, symbol=None):
        with self.lock:
            active = self.state.get("active")
            if not active or active.get("owner") != "EXPIRYEDGE_AI" or active["id"] != trade_id:
                raise LiveBlocked("The selected ExpiryEdge AI trade is no longer active")
            self.request_exit(trade_id)
            return self.expiryedge_ai_status(symbol or active["symbol"])

    def entry_levels(self, symbol, signal):
        contract = Contract(**signal["contract"])
        control = self.state["daily_controls"][symbol]
        entry = copy.deepcopy(signal["entry"])
        cap = self.settings().aqte_live_risk_per_trade
        if signal.get("source") == "expiryedge_ai":
            cap = EXPIRYEDGE_AI_RISK_CAP
            entry["stop"] = round_tick(
                entry["maximum"] * (1 - EXPIRYEDGE_AI_STOP_FRACTION),
                contract.tick_size,
                up=True,
            )
            entry["target"] = None
        elif signal.get("source") == "morning":
            distance = entry.get("risk_distance")
            if not isinstance(distance, (int, float)) or not math.isfinite(distance) or distance <= 0:
                raise EntrySkipped("Morning ATR/premium-based risk distance is unavailable")
            entry["stop"] = round_tick(entry["maximum"] - distance, contract.tick_size)
            entry["target"] = round_tick(entry["maximum"] + distance * 3, contract.tick_size, up=True)
        elif str(signal.get("strategy")).startswith("quick_scalp"):
            entry = self.scalp_levels(contract, entry, cap)
        else:
            distance = entry["maximum"] * control["stop_percent"] / 100
            entry["stop"] = round_tick(max(contract.tick_size, entry["maximum"] - distance), contract.tick_size)
            entry["target"] = round_tick(entry["maximum"] + (entry["maximum"] - entry["stop"]) * control["target_rr"],
                                         contract.tick_size, up=True)
        if entry["quantity"] != contract.lot_size:
            raise LiveBlocked("Live pilot permits exactly one lot")
        valid_levels = (0 < entry["stop"] < entry["maximum"] if signal.get("source") == "expiryedge_ai"
                        else 0 < entry["stop"] < entry["maximum"] < entry["target"])
        if not valid_levels:
            # Signal-specific (e.g. a one-tick premium): skip this index without fault-stopping automation.
            raise EntrySkipped("Premium too small for valid live entry, stop and target levels")
        risk = (entry["maximum"] - entry["stop"]) * contract.lot_size + self.costs(
            entry["maximum"], contract.lot_size) + self.costs(entry["stop"], contract.lot_size)
        if signal.get("source") == "expiryedge_ai":
            if risk > cap:
                raise EntrySkipped("One Zerodha lot exceeds the INR 3,000 ExpiryEdge AI per-trade risk limit")
            reason = self.expiryedge_ai_loss_budget_reason(risk)
            if reason:
                raise EntrySkipped(reason)
            return entry, risk
        reward = (entry["target"] - entry["maximum"]) * contract.lot_size - self.costs(
            entry["maximum"], contract.lot_size) - self.costs(entry["target"], contract.lot_size)
        if reward / risk < 1.5:
            raise EntrySkipped("Configured reward/risk after estimated costs is below 1.5")
        entry["reward_risk"] = round(reward / risk, 2)
        if risk > cap:
            raise EntrySkipped("One lot exceeds live per-trade risk limit")
        reason = self.loss_budget_reason(symbol, risk)
        if reason:
            raise EntrySkipped(reason)
        return entry, risk

    def scalp_levels(self, contract, entry, cap):
        """Largest allowed scalp tier whose one-lot risk fits the cap with net reward/risk >= 1.5."""
        maximum, quantity, size = entry["maximum"], contract.lot_size, contract.tick_size
        for points in sorted(entry.get("points_allowed") or (), reverse=True):
            stop = round_tick(maximum - points * entry["stop_ratio"], size)
            target = round_tick(maximum + points, size, up=True)
            if not 0 < stop < maximum < target:
                continue
            risk = (maximum - stop) * quantity + self.costs(maximum, quantity) + self.costs(stop, quantity)
            reward = (target - maximum) * quantity - self.costs(maximum, quantity) - self.costs(target, quantity)
            if reward / risk >= 1.5 and risk <= cap:
                return {**entry, "stop": stop, "target": target, "points": points}
        raise EntrySkipped("No quick-scalp tier fits the live per-trade risk limit with reward/risk >= 1.5")

    def costs(self, price, quantity):
        policy = Policy()
        return policy.brokerage_per_order + price * quantity * policy.turnover_cost_fraction

    def confirm(self, proposal_id):
        with self.lock:
            proposal = self.proposals.pop(proposal_id, None)
            if proposal is None or time.time() >= proposal["expires_at"]:
                raise LiveBlocked("Order approval expired or already used; review a new proposal")
            owner = proposal.get("owner", "AQTE")
            if owner == "QUANTUMEDGE" and self.quantumedge.ml.mode not in ("off", "shadow"):
                ml = proposal["execution_context"].get("quantumedge_ml") or {}
                if ml.get("state") != "PASS" or ml.get("model_id") != self.quantumedge.ml.model_id:
                    raise EntrySkipped("QuantumEdge proposal has no current LightGBM approval")
            broker = self.broker()
            with self.metrics.measure("execution.risk_guard"):
                book = self.entry_guard(broker, owner)
            if proposal["setup_key"] in self.state["used"]:
                raise LiveBlocked("This strategy candle was already submitted")
            # Re-evaluate the backend setup; never trust browser prices or quantity.
            current = self.owner_proposal(owner, proposal, book["busy"])
            self.proposals.pop(current["id"], None)
            # Same contract and strategy candle, and the price cap may only fall: never chase a higher ask.
            if current["contract"] != proposal["contract"] or current["setup_key"] != proposal["setup_key"] or (
                current["entry"]["maximum"] > proposal["entry"]["maximum"]
            ):
                raise EntrySkipped("Signal or entry levels changed; review a new proposal")
            if owner == "QUANTUMEDGE" and (
                current.get("futures_invalidation") != proposal.get("futures_invalidation")
            ):
                raise EntrySkipped("Price-action stop changed; review a new proposal")
            if current["risk"] > proposal["risk"]:
                raise EntrySkipped("Rechecked risk exceeds the approved risk; review a new proposal")
            if owner == "QUANTUMEDGE" and current["entry"]["quantity"] != proposal["entry"]["quantity"]:
                raise EntrySkipped("Rechecked quantity differs from the AI-approved quantity")
            # Use the rechecked tier/stop/target, not an obsolete higher-risk plan.
            quantumedge_ml = proposal["execution_context"].get("quantumedge_ml") if owner == "QUANTUMEDGE" else None
            proposal = {**current, "expires_at": proposal["expires_at"]}
            reason = (self.quantedge_loss_budget_reason(proposal["risk"]) if owner == "QUANTEDGE"
                      else self.quantumedge_loss_budget_reason(proposal["risk"]) if owner == "QUANTUMEDGE"
                      else self.expiryedge_loss_budget_reason(proposal["risk"]) if owner == "EXPIRYEDGE"
                      else self.expiryedge_ai_loss_budget_reason(proposal["risk"]) if owner == "EXPIRYEDGE_AI"
                      else self.loss_budget_reason(proposal["symbol"], proposal["risk"]))
            if reason:
                raise EntrySkipped(reason)
            control = ({"trail_start_r": 1.0, "daily_loss": 1500} if owner == "QUANTEDGE"
                       else {"trail_start_r": 1.0, "daily_loss": self.state["quantumedge"]["daily_loss_limit"]} if owner == "QUANTUMEDGE"
                       else {"trail_start_r": EXPIRYEDGE_TRAIL_START_R, "daily_loss": self.settings().aqte_live_daily_loss}
                       if owner == "EXPIRYEDGE"                        else {
                           "trail_start_r": 1.0, "trail_gap_r": EXPIRYEDGE_AI_TRAIL_GAP_R,
                           "breakeven_on_start": True, "daily_loss": EXPIRYEDGE_AI_DAILY_LOSS_CAP,
                       } if owner == "EXPIRYEDGE_AI" else self.state["daily_controls"][proposal["symbol"]])
            c, entry = proposal["contract"], proposal["entry"]
            verified = Contract(**c)
            if verified.symbol != proposal["symbol"] or verified.exchange != (
                "BFO" if verified.symbol == "SENSEX" else "NFO"
            ) or datetime.fromisoformat(verified.expiry).date() < datetime.fromtimestamp(time.time(), IST).date():
                raise LiveBlocked("Contract exchange, underlying or expiry does not match the approved option")
            key = f'{c["exchange"]}:{c["trading_symbol"]}'
            with self.metrics.measure("broker.quote"):
                raw = broker.quote([key])[key]
            from services.aqte_service import normalize
            quote = normalize(proposal["symbol"], "option", {
                **raw, "exchange_timestamp": raw.get("timestamp"), "volume_traded": raw.get("volume"),
            }, time.time())
            now = time.time()
            if quote.token != c["token"]:
                raise LiveBlocked("Broker quote token does not match the approved option contract")
            if not -CLOCK_SKEW_SECONDS <= now - quote.at <= 5 or not 0 < quote.bid <= quote.ask or (
                quote.ask_quantity < entry["quantity"] or quote.ask > entry["maximum"] or
                quote.ask <= entry["stop"] or (quote.ask - quote.bid) / quote.ask > 0.03
            ):
                raise EntrySkipped("Fresh broker ask/depth does not fit the approved no-chase limit")
            with self.metrics.measure("broker.margins"):
                available = float(broker.margins("equity")["available"]["cash"])
            if not math.isfinite(available) or available < entry["maximum"] * entry["quantity"] + self.costs(
                entry["maximum"], entry["quantity"]
            ):
                # Owner trades can tie up margin for a while; retry instead of disarming automation.
                raise EntrySkipped("Insufficient broker cash for the approved quantity; retrying")
            if time.time() >= proposal["expires_at"]:
                raise EntrySkipped("Approval expired during broker checks; review again")
            market = self.service()
            with market.lock, market.health_lock:
                if market.engine.contracts.get(c["token"]) != verified:
                    raise EntrySkipped("Contract metadata changed during broker checks; review a fresh proposal")
                if not market.started or market.failed.is_set() or market.engine.killed or (
                    market.feed_connected is False or
                    any(gap["symbol"] == proposal["symbol"] for gap in market.gaps.values()) or
                    (market.evaluators is not None and (
                        market.configured_days.get(c["exchange"]) != day(time.time()) or market.subscription_error)) or
                    not market.engine.fresh(market.engine.options.get(c["token"]), time.time()) or
                    not market.engine.fresh(market.engine.spot.get(proposal["symbol"]), time.time()) or
                    not market.engine.fresh(market.engine.future.get(proposal["symbol"]), time.time())
                ):
                    raise EntrySkipped("Streaming quote became stale during broker checks")
                latest = self.owner_proposal(owner, proposal, book["busy"])
                self.proposals.pop(latest["id"], None)
                if latest["contract"] != c or latest["setup_key"] != proposal["setup_key"] or (
                    latest["risk"] > proposal["risk"] or latest["entry"]["maximum"] > entry["maximum"] or
                    quote.ask > latest["entry"]["maximum"] or quote.ask <= latest["entry"]["stop"]
                ):
                    raise EntrySkipped("Latest signal/risk no longer fits the approved broker quote")
                if owner == "QUANTUMEDGE" and (
                    latest.get("futures_invalidation") != proposal.get("futures_invalidation")
                ):
                    raise EntrySkipped("Latest price-action stop changed; review a new proposal")
                if time.time() >= proposal["expires_at"]:
                    raise EntrySkipped("Approval expired during final signal checks")
                if owner == "QUANTUMEDGE":
                    if latest["entry"]["quantity"] != entry["quantity"]:
                        raise EntrySkipped("Latest quantity differs from the AI-approved quantity")
                    if self.quantumedge.ml.mode not in ("off", "shadow"):
                        quantumedge_ml = self.quantumedge.ml.assess(latest, time.time())
                        if not quantumedge_ml["allows_review"]:
                            raise EntrySkipped("Latest setup no longer passes the QuantumEdge ML gate")
                    latest["execution_context"]["quantumedge_ml"] = quantumedge_ml
                proposal = {**latest, "expires_at": proposal["expires_at"]}
                if owner == "QUANTUMEDGE":
                    proposal.pop("ml_features", None)
                entry, now = proposal["entry"], time.time()
            # Persist the unique intent BEFORE sending. A timeout is not a rejection.
            active = {
                "id": ("QEP" + uuid4().hex[:13]) if owner == "QUANTEDGE" else (
                    "QEI" + uuid4().hex[:13]) if owner == "QUANTUMEDGE" else (
                    "XEA" + uuid4().hex[:13]) if owner == "EXPIRYEDGE" else (
                    "EAI" + uuid4().hex[:13]) if owner == "EXPIRYEDGE_AI" else uuid4().hex[:16],
                "owner": owner, "symbol": proposal["symbol"], "contract": c,
                "strategy": proposal.get("strategy"),
                "execution_context": copy.deepcopy(proposal["execution_context"]),
                "quantity": entry["quantity"], "limit": entry["maximum"], "stop": entry["stop"],
                "initial_stop": entry["stop"], "target": entry["target"], "peak": 0,
                "trailing_active": False,
                "trail_start_r": control["trail_start_r"], "daily_loss_limit": control["daily_loss"],
                "trail_gap_r": control.get("trail_gap_r", 1.0),
                "breakeven_on_start": control.get("breakeven_on_start", False),
                "state": "ENTRY_UNKNOWN", "entry_id": None, "protect_id": None,
                "filled": 0, "entry_price": 0, "entry_at": now, "account": self.state["account"],
                "signal_at": proposal["signal_at"],
                "setup_key": proposal["setup_key"],
                "entry_day": day(now), "exit_requested": None, "error": None,
                **({"risk": proposal["risk"]} if owner == "QUANTUMEDGE" else {}),
                **({
                    "trailing_mode": "SMART_ATR_STRUCTURE",
                    "trailing_status": "WAITING_FOR_1R",
                } if owner == "QUANTUMEDGE" and self.quantumedge.smart_trailing_stop_enabled() else {}),
                **({
                    "futures_invalidation": copy.deepcopy(proposal["futures_invalidation"]),
                    "structure_checked_at": proposal["futures_invalidation"]["signal_bar_at"],
                    "futures_invalidation_status": "MONITORING",
                } if owner == "QUANTUMEDGE" and proposal.get("futures_invalidation") else {}),
            }
            if owner == "EXPIRYEDGE":
                active["algo"] = proposal["algo"]
            if owner == "QUANTUMEDGE" and self.state.get("active"):
                self.state["quantumedge_positions"].append(active)
            else:
                self.state["active"] = active
            self.state["daily_entries"].append(dict(id=active["id"], owner=owner, symbol=active["symbol"], at=now,
                                                   filled=False, pending=True, token=c["token"], price=entry["maximum"]))
            if owner == "EXPIRYEDGE":
                self.state["daily_entries"][-1]["algo"] = proposal["algo"]
            self.state["used"].append(proposal["setup_key"])
            self.save("ENTRY_INTENT", proposal=proposal, tag=active["id"] + "E", execution=active)
            self.metrics.observe("execution.signal_to_intent", max(0, now - proposal["signal_at"]) * 1000)
            self.metrics.increment("orders_submitted")
            try:
                with self.metrics.measure("broker.entry_submission"):
                    order_id = broker.place_order(
                        variety="regular", exchange=c["exchange"], tradingsymbol=c["trading_symbol"],
                        transaction_type="BUY", quantity=entry["quantity"], product="MIS",
                        order_type="LIMIT", price=entry["maximum"], validity="IOC", tag=active["id"] + "E")
                if not order_id:
                    raise ValueError("Broker did not return an order ID")
                active.update(entry_id=str(order_id), entry_ack_at=time.time(), state="ENTRY_PENDING")
                self.save("ENTRY_ACK", order_id=str(order_id), execution=active)
                self.metrics.increment("orders_acknowledged")
            except Exception:
                logger.exception("AQTE live entry outcome uncertain; automatic resubmission prohibited")
                active["error"] = "Entry outcome uncertain; reconcile broker order book. Do not retry."
                self.state["armed_day"] = None
                self.save("ENTRY_UNCERTAIN", execution=active)
                self.metrics.increment("orders_unknown")
            return self.status()

    def request_exit(self, trade_id):
        with self.lock:
            if not self.ready:
                raise LiveBlocked("Live journal is unavailable; manage the position in Kite")
            active = self.find_active_trade(trade_id)
            owner = (active or {}).get("owner", "AQTE")
            label = OWNER_LABELS.get(owner, "AQTE")
            if self.state["killed"] or self.state.get("flatten_pending"):
                raise LiveBlocked(f"{label} emergency stop is active; monitor the algorithm square-off in Kite")
            if not active or active["id"] != trade_id:
                raise LiveBlocked("The selected algorithm trade is no longer active; refresh before acting")
            if active["entry_day"] != day(time.time()):
                raise LiveBlocked("Previous-session trade requires reconciliation in Kite")
            if active["filled"] <= active.get("exited", 0):
                raise LiveBlocked("No confirmed remaining fill to close; inspect the pending order in Kite")
            if owner == "QUANTEDGE":
                self.state["quantedge"]["enabled"] = False
                self.proposals = {key: value for key, value in self.proposals.items()
                                  if value.get("owner") != "QUANTEDGE"}
            elif owner == "QUANTUMEDGE":
                self.state["quantumedge"]["enabled"] = False
                self.proposals = {key: value for key, value in self.proposals.items()
                                  if value.get("owner") != "QUANTUMEDGE"}
            elif owner == "EXPIRYEDGE":
                algos = self.state["expiryedge"]["algos"]
                if active.get("algo") in algos:
                    algos[active["algo"]] = False
                self.proposals = {key: value for key, value in self.proposals.items()
                                  if value.get("owner") != "EXPIRYEDGE"}
            elif owner == "EXPIRYEDGE_AI":
                self.state["expiryedge_ai"]["enabled"] = False
                self.proposals = {key: value for key, value in self.proposals.items()
                                  if value.get("owner") != "EXPIRYEDGE_AI"}
            else:
                self.state["automation_on"] = False
                self.state["automation_wanted"] = False
                self.waiting = None
                self.proposals = {key: value for key, value in self.proposals.items()
                                  if value.get("owner", "AQTE") != "AQTE"}
            if not active["exit_requested"]:
                active.update(exit_requested="MANUAL_EXIT", exit_request_at=time.time())
            # The monitor reconciles identity/quantity, then modifies only this trade's existing sell order.
            self.save("MANUAL_EXIT_REQUESTED", trade_id=trade_id, scope=f"SELECTED_{owner}_TRADE",
                      execution=active, **({"algo": active["algo"]} if active.get("algo") else {}))
            return self.status()

    def find_order(self, orders, active, leg):
        field = "entry_id" if leg == "E" else "protect_id"
        order_id = active[field]
        found = [o for o in orders if (str(o["order_id"]) == order_id if order_id else o.get("tag") == active["id"] + leg)]
        if len(found) > 1:
            raise LiveBlocked("Duplicate tagged broker orders; manual intervention required")
        if not found:
            return None
        order = found[0]
        c = active["contract"]
        if order["exchange"] != c["exchange"] or order["tradingsymbol"] != c["trading_symbol"] or (
            order["transaction_type"] != ("BUY" if leg == "E" else "SELL") or order["product"] != "MIS" or
            int(order["quantity"]) != (active["quantity"] if leg == "E" else active["filled"])
        ):
            raise LiveBlocked("Broker order identity mismatch")
        active[field] = str(order["order_id"])
        return order

    def mutation(self, kind, broker, active, method, **kwargs):
        if method == "modify_order":
            # Count attempts: a timed-out modify may still have been applied by Kite.
            active["modifications"] = active.get("modifications", 0) + 1
        self.save(kind + "_INTENT", trade_id=active["id"], **kwargs)
        try:
            return getattr(broker, method)(**kwargs)
        except Exception:
            active["error"] = f"{kind} outcome uncertain; reconciliation required"
            self.state["armed_day"] = None
            self.save(kind + "_UNCERTAIN")
            logger.exception("AQTE live %s failed; preserving existing protection", kind)
            raise

    @staticmethod
    def quantumedge_price_action_exit(active, bars, now):
        invalidation = active.get("futures_invalidation")
        if not isinstance(invalidation, dict):
            return None, None
        side = active.get("contract", {}).get("side")
        level = invalidation.get("level")
        signal_bar_at = invalidation.get("signal_bar_at")
        if (side not in ("CE", "PE") or not isinstance(level, (int, float))
                or not math.isfinite(level) or not isinstance(signal_bar_at, (int, float))
                or not math.isfinite(signal_bar_at)):
            return None, None
        cursor = max(float(signal_bar_at), float(active.get("structure_checked_at") or signal_bar_at))
        latest_checked = None
        for index, bar in enumerate(bars):
            closed_at = float(bar["at"]) + 60
            if closed_at <= cursor or closed_at > now:
                continue
            previous = bars[index - 1] if index else None
            contiguous = previous is not None and bar["at"] - previous["at"] == 60
            if contiguous:
                bearish_confirmation = (
                    side == "CE" and bar["close"] < level and bar["close"] < bar["open"]
                    and bar["close"] < previous["close"]
                )
                bullish_confirmation = (
                    side == "PE" and bar["close"] > level and bar["close"] > bar["open"]
                    and bar["close"] > previous["close"]
                )
                if bearish_confirmation or bullish_confirmation:
                    return "PRICE_ACTION_INVALIDATION", closed_at
            cursor = closed_at
            latest_checked = closed_at
        return None, latest_checked

    def reconcile(self):
        with self.lock:
            if not self.ready:
                return
            trade_ids = [trade["id"] for trade in self.active_trades()]
            if not trade_ids:
                return
            broker = self.broker()
            account = broker.profile()["user_id"]
            orders = broker.orders()
            positions = broker.positions()["net"]
            for trade_id in trade_ids:
                active = self.find_active_trade(trade_id)
                if active is None:
                    continue
                if account != active["account"]:
                    raise LiveBlocked("Active live position belongs to a different Kite account")
                current = self.state.get("active")
                if current and current.get("id") == trade_id:
                    self._reconcile_active(broker, orders, positions)
                    if self.state.get("active") is None and self.state["quantumedge_positions"]:
                        self.state["active"] = self.state["quantumedge_positions"].pop(0)
                    continue
                self._reconcile_extra_trade(trade_id, broker, orders, positions)

    def _reconcile_extra_trade(self, trade_id, broker, orders, positions):
        extra_positions = self.state["quantumedge_positions"]
        active = next((trade for trade in extra_positions if trade.get("id") == trade_id), None)
        if active is None:
            return
        previous = self.state.get("active")
        extra_positions.remove(active)
        if previous is not None:
            extra_positions.insert(0, previous)
        self.state["active"] = active
        try:
            self._reconcile_active(broker, orders, positions)
        finally:
            current = self.state.get("active")
            if previous is not None:
                extra_positions.remove(previous)
                self.state["active"] = previous
                if current is not None and current.get("id") == trade_id:
                    extra_positions.append(current)
            elif current is None and extra_positions:
                self.state["active"] = extra_positions.pop(0)

    def _reconcile_active(self, broker, orders, broker_positions):
        with self.lock:
            active = self.state["active"]
            if not active or not self.ready:
                return
            if active["entry_day"] != day(time.time()):
                raise LiveBlocked("Previous-session live trade requires reconciliation in Kite before any further orders")
            entry = self.find_order(orders, active, "E")
            if entry is None:
                raise LiveBlocked("Entry outcome unknown: no tagged order in broker book; no retry will be sent")
            filled = int(entry["filled_quantity"])
            if not 0 <= filled <= active["quantity"]:
                raise LiveBlocked("Unexpected broker filled quantity")
            active["broker_status"] = ("PARTIALLY_FILLED" if 0 < filled < active["quantity"]
                                       and entry["status"] not in TERMINAL else entry["status"])
            active["broker_filled_quantity"] = filled
            active["status_message"] = entry.get("status_message")
            previous = self.opportunities.get(active.get("setup_key"))
            if previous and (previous.get("broker_status"), previous.get("broker_filled_quantity")) != (
                active["broker_status"], filled
            ):
                record = {**previous, "state": "ACCEPTED", "at": time.time(),
                          "reason": "Broker submission reconciled; fills and protection remain authoritative",
                          "broker_order_id": active["entry_id"], "broker_status": active["broker_status"],
                          "broker_filled_quantity": filled}
                self.save("OPPORTUNITY", record=record)
                self.opportunities[record["key"]] = record
            for intent in self.state["daily_entries"]:
                if intent["id"] == active["id"]:
                    observed = dict(filled=filled > 0, pending=entry["status"] not in TERMINAL)
                    if any(intent[key] != value for key, value in observed.items()):
                        intent.update(observed)
                        self.save("DAILY_ENTRY_RECONCILED", order_id=entry["order_id"], **observed)
            if entry["status"] not in TERMINAL:
                # IOC should terminate promptly. Cancel remaining quantity, then await broker confirmation.
                if (filled or time.time() - active["entry_at"] > 10) and not active.get("cancel_requested"):
                    active["cancel_requested"] = True
                    self.mutation("ENTRY_CANCEL", broker, active, "cancel_order",
                                  variety="regular", order_id=active["entry_id"])
                    self.save("ENTRY_CANCEL_ACK")
                return
            if filled == 0:
                self.save("ENTRY_UNFILLED", status=entry["status"], reason=entry.get("status_message"))
                self.state["active"] = None
                self.save("ENTRY_FINISHED")
                return
            active["filled"], active["entry_price"] = filled, float(entry["average_price"])
            if not math.isfinite(active["entry_price"]) or active["entry_price"] <= 0:
                raise LiveBlocked("Broker fill price unavailable")
            if not active.get("fill_at"):
                active["fill_at"] = time.time()
                self.metrics.observe("execution.intent_to_confirmed_fill", max(0, active["fill_at"] - active["entry_at"]) * 1000)
                self.metrics.increment("orders_filled")
            matches = [p for p in broker_positions
                       if int(p["instrument_token"]) == active["contract"]["token"] and p["product"] == "MIS"]
            quantity = sum(int(p["quantity"]) for p in matches)
            protection = self.find_order(orders, active, "S")
            active["protection_confirmed"] = bool(
                protection and protection["status"] == "TRIGGER PENDING" and protection["order_type"] == "SL")
            exited = int(protection["filled_quantity"]) if protection else 0
            # A zero Kite position is authoritative proof that the owner closed the position.
            # Cancel only our owned protective order, then remove the stale active journal.
            if quantity == 0 and filled > exited:
                if (protection is not None and protection["status"] not in TERMINAL
                        and not active.get("manual_close_cancel_requested")):
                    active["manual_close_cancel_requested"] = True
                    self.mutation("MANUAL_CLOSE_STOP_CANCEL", broker, active, "cancel_order",
                                  variety="regular", order_id=active["protect_id"])
                    self.save("MANUAL_CLOSE_RECONCILING", trade_id=active["id"])
                    return
                if active.get("manual_close_cancel_requested") and protection is not None \
                        and protection["status"] not in TERMINAL:
                    active["state"] = "MANUAL_CLOSE_PENDING"
                    self.save("MANUAL_CLOSE_PENDING", trade_id=active["id"])
                    return
                manual_fills = []
                for order in orders:
                    if not (
                        order.get("exchange") == active["contract"]["exchange"]
                        and order.get("tradingsymbol") == active["contract"]["trading_symbol"]
                        and order.get("product") == "MIS"
                        and order.get("transaction_type") == "SELL"
                        and order.get("tag") != active["id"] + "S"
                        and order.get("status") in TERMINAL
                        and int(order.get("filled_quantity") or 0) > 0
                    ):
                        continue
                    stamp = order.get("order_timestamp")
                    if isinstance(stamp, str):
                        try:
                            stamp = datetime.fromisoformat(stamp)
                            stamp = stamp.replace(tzinfo=IST).timestamp() if stamp.tzinfo is None else stamp.timestamp()
                        except ValueError:
                            stamp = None
                    elif isinstance(stamp, datetime):
                        stamp = (stamp.replace(tzinfo=IST) if stamp.tzinfo is None else stamp).timestamp()
                    else:
                        stamp = None
                    if stamp is not None and stamp >= active["entry_at"]:
                        manual_fills.append(order)
                manual_quantity = 0
                manual_value = 0.0
                for order in manual_fills:
                    qty = int(order.get("filled_quantity") or 0)
                    price = float(order.get("average_price") or 0)
                    if price > 0 and math.isfinite(price):
                        manual_quantity += qty
                        manual_value += qty * price
                required = max(0, filled - exited)
                manual_exit_price = manual_value / manual_quantity if manual_quantity >= required > 0 else None
                protected_price = float(protection.get("average_price") or 0) if protection else 0
                protected_value = exited * protected_price if exited and protected_price > 0 and math.isfinite(protected_price) else 0
                exit_proceeds = protected_value
                exit_quantity = exited
                if manual_exit_price is not None:
                    exit_proceeds += required * manual_exit_price
                    exit_quantity += required
                exit_price = exit_proceeds / exit_quantity if exit_quantity == filled > 0 else None
                if exit_price is None:
                    broker_row = next((row for row in matches
                                       if int(row.get("quantity") or 0) == 0), None)
                    if broker_row:
                        sold = int(broker_row.get("sell_quantity") or 0)
                        price = float(broker_row.get("sell_price") or 0)
                        if sold >= required > 0 and price > 0 and math.isfinite(price):
                            exit_price = price
                trade_id = active["id"]
                if exit_price is not None:
                    trade = {**active, "exit_at": time.time(), "exit_price": exit_price,
                             "exit_reason": "MANUAL_KITE_EXIT",
                             "exit_quantity": filled,
                             "net_pnl": round((exit_price - active["entry_price"]) * filled
                                              - self.costs(active["entry_price"], filled)
                                              - self.costs(exit_price, filled), 2)}
                    self.state["trades"].append(trade)
                    self.state["active"] = None
                    self.save("LIVE_CLOSED", trade=trade)
                else:
                    self.state["active"] = None
                    self.save("MANUAL_EXIT_RECONCILED_UNVERIFIED", trade_id=trade_id,
                              reason="Kite net position is zero; exit price unavailable")
                return
            # A reduced but non-zero position is ambiguous and fails closed.
            if quantity < filled - exited:
                raise LiveBlocked("Live quantity differs from AQTE fills; possible manual intervention. Manage in Kite.")
            active["exited"] = exited
            if protection is None:
                if active["protect_id"] or active["state"] in ("PROTECTION_UNKNOWN", "PROTECTION_PENDING"):
                    raise LiveBlocked("Protective order outcome unknown; inspect Kite immediately. No duplicate SELL will be sent.")
                active.update(state="PROTECTION_UNKNOWN")
                c = active["contract"]
                stop = active["stop"]
                limit = round_tick(max(c["tick_size"], stop - max(2 * c["tick_size"], stop * 0.01)), c["tick_size"])
                order_id = self.mutation(
                    "PROTECTION", broker, active, "place_order", variety="regular",
                    exchange=c["exchange"], tradingsymbol=c["trading_symbol"], transaction_type="SELL",
                    quantity=filled, product="MIS", order_type="SL", trigger_price=stop,
                    price=limit, validity="DAY", tag=active["id"] + "S")
                if not order_id:
                    raise LiveBlocked("Protection acknowledgement missing; inspect Kite immediately")
                active.update(protect_id=str(order_id), state="PROTECTION_PENDING")
                self.save("PROTECTION_ACK", order_id=str(order_id), filled=filled)
                return
            if protection["status"] == "COMPLETE":
                exit_price = float(protection["average_price"])
                if exited != filled or not math.isfinite(exit_price) or exit_price <= 0:
                    raise LiveBlocked("Unexpected protective exit fill")
                # The broker can fill its SL between monitor passes, before any exit request.
                exit_reason = ("STOP_TRIGGERED" if protection["order_type"] in ("SL", "SL-M")
                               else active["exit_requested"] or "BROKER_EXIT")
                trade = {**active, "exit_at": time.time(), "exit_price": exit_price,
                         "exit_reason": exit_reason,
                         "net_pnl": round((exit_price - active["entry_price"]) * filled -
                                          self.costs(active["entry_price"], filled) - self.costs(exit_price, filled), 2)}
                self.state["trades"].append(trade)
                self.state["active"] = None
                self.save("LIVE_CLOSED", trade=trade)
                return
            if protection["status"] in ("CANCELLED", "REJECTED"):
                raise LiveBlocked(f"Protective stop {protection['status']}: {protection.get('status_message')}; manage in Kite immediately")
            if protection["status"] not in ("TRIGGER PENDING", "OPEN"):
                active["state"] = "PROTECTION_PENDING"
                return
            if active["protection_confirmed"] and not active.get("protect_at"):
                active["protect_at"] = time.time()
            active["state"] = "PROTECTED" if protection["status"] == "TRIGGER PENDING" else "EXIT_PENDING"
            # Acknowledged modify/cancel must settle before another mutation is considered.
            if active.get("modify"):
                expected = active["modify"]
                if protection["order_type"] != expected["order_type"] or abs(float(protection["price"]) - expected["price"]) > 1e-6 or (
                    expected["order_type"] == "SL" and abs(float(protection["trigger_price"]) - expected["trigger_price"]) > 1e-6
                ):
                    raise LiveBlocked("Order modification outcome unresolved; no further mutation will be sent")
                active.pop("modify")
            if protection["order_type"] == "SL" and protection["status"] == "TRIGGER PENDING":
                broker_stop = float(protection["trigger_price"])
                if not math.isfinite(broker_stop) or broker_stop < active["stop"] - 1e-6:
                    raise LiveBlocked("Broker protective trigger is below the last confirmed stop; inspect Kite")
                if broker_stop > active["stop"]:
                    active["stop"] = broker_stop
                    active["trailing_active"] = True
                    active["trail_at"] = time.time()
                    self.save("TRAIL_CONFIRMED", stop=broker_stop, order_id=active["protect_id"])
            market = self.service()
            with market.lock:
                check_at = time.time()
                engine = market.engine
                quote = engine.options.get(active["contract"]["token"])
                fresh = engine.fresh(quote, check_at)
                future = engine.future.get(active["symbol"])
                future_fresh = engine.fresh(future, check_at)
                future_bars = (
                    tuple(engine.book.closed.get(("future", future.token, 60), ()))
                    if future is not None else ()
                )
                option_bars = tuple(engine.book.closed.get(
                    ("option", active["contract"]["token"], 60),
                ) or ())
                healthy = market.started and not market.failed.is_set()
            now = time.time()
            has_price_action_stop = (
                active.get("owner") == "QUANTUMEDGE" and active.get("futures_invalidation")
            )
            if has_price_action_stop:
                active["futures_invalidation_status"] = (
                    "MONITORING" if healthy and fresh and future_fresh else
                    "FUTURES_FEED_UNAVAILABLE" if not future_fresh else "MARKET_DATA_UNAVAILABLE"
                )
            minute = datetime.fromtimestamp(now, IST).hour * 60 + datetime.fromtimestamp(now, IST).minute
            reason = active["exit_requested"]
            if self.state["killed"]:
                reason = "EMERGENCY_STOP"
            if minute >= 925:
                reason = reason or "SESSION_EXIT"
            if not healthy or not fresh:
                active["error"] = "Quote/recorder unavailable. Broker stop remains in place; monitor in Kite."
                self.state["armed_day"] = None
                self.save("STALE_PROTECTED")
                return
            if not 0 < quote.bid <= quote.ask:
                raise LiveBlocked("Live bid/ask invalid; retaining broker stop")
            if has_price_action_stop and future_fresh:
                invalidation_reason, checked_at = self.quantumedge_price_action_exit(
                    active, future_bars, now,
                )
                if checked_at is not None:
                    active["structure_checked_at"] = checked_at
                if invalidation_reason:
                    active["futures_invalidation_status"] = "TRIGGERED"
                    reason = reason or invalidation_reason
            daily_pnl = sum(t["net_pnl"] for t in self.state["trades"] if day(t["entry_at"]) == day(now))
            marked_pnl = daily_pnl + (quote.bid - active["entry_price"]) * filled - self.costs(
                active["entry_price"], filled) - self.costs(quote.bid, filled)
            index_pnl = sum(t["net_pnl"] for t in self.state["trades"]
                            if t["symbol"] == active["symbol"] and day(t["entry_at"]) == day(now) and (
                                active.get("owner") not in ("QUANTEDGE", "EXPIRYEDGE_AI") or
                                t.get("owner") == active.get("owner")
                            ))
            open_pnl = marked_pnl - daily_pnl
            if marked_pnl <= -self.settings().aqte_live_daily_loss or (
                index_pnl + open_pnl <= -active.get("daily_loss_limit", self.settings().aqte_live_daily_loss)
            ):
                reason = reason or "DAILY_LOSS"
            if active.get("target") is not None and quote.bid >= active["target"]:
                reason = reason or "TARGET"
            if active["entry_price"] <= active["initial_stop"]:
                reason = reason or "FILL_BELOW_STOP"
            if quote.bid <= active["stop"]:
                reason = reason or "STOP_CROSSED"
            if str(active.get("strategy", "")).startswith("morning_"):
                morning = self.morning_service()
                if morning is not None:
                    reason = reason or morning.exit_reason(active, now)
            smart_stop = None
            smart_status = None
            if (not reason and protection["status"] == "TRIGGER PENDING"
                    and active.get("trailing_mode") == "SMART_ATR_STRUCTURE"):
                active["peak"] = max(active.get("peak", 0), quote.bid)
                smart_stop, smart_status = self.quantumedge_smart_trailing_stop(
                    active, option_bars, now,
                )
                active["trailing_status"] = smart_status
                if smart_stop is not None:
                    smart_stop = round_tick(smart_stop, active["contract"]["tick_size"], up=True)
                    if smart_stop > active["stop"] + active["contract"]["tick_size"] / 2 \
                            and quote.bid <= smart_stop:
                        active["trailing_status"] = "SMART_TRAIL_CROSSED"
                        reason = "SMART_TRAIL_CROSSED"
            # Modify the SAME sell order, never create a competing target/exit order.
            c = active["contract"]
            if reason or protection["status"] == "OPEN":
                price = round_tick(max(c["tick_size"], quote.bid - c["tick_size"] * 2), c["tick_size"])
                expected = {"order_type": "LIMIT", "price": price, "trigger_price": 0}
                # A resting SELL limit at or below the new price is still marketable; re-modifying burns Kite's budget.
                if protection["order_type"] == "LIMIT" and float(protection["price"]) <= price + 1e-6:
                    return
                if active.get("modifications", 0) >= KITE_MAX_MODIFICATIONS:
                    raise LiveBlocked("Kite 25-modification limit reached on the exit order; exit manually in Kite")
                active.update(exit_requested=reason or "STOP_TRIGGERED", modify=expected)
                active.setdefault("exit_request_at", now)
                self.mutation("EXIT_REPRICE", broker, active, "modify_order", variety="regular",
                              order_id=active["protect_id"], **expected)
                self.save("EXIT_REPRICE_ACK")
            else:
                active["peak"] = max(active["peak"], quote.bid)
                distance = active["entry_price"] - active["initial_stop"]
                remaining = KITE_MAX_MODIFICATIONS - EXIT_MODIFY_RESERVE - active.get("modifications", 0)
                trail_gap = distance * active.get("trail_gap_r", 1.0)
                trail_start = distance * active.get("trail_start_r", 1.0)
                if distance > 0 and remaining > 0 and active["peak"] >= active["entry_price"] + trail_start:
                    if smart_stop is not None:
                        stop_candidate = smart_stop
                    elif active.get("breakeven_on_start"):
                        trail_gap_threshold = active["entry_price"] + trail_start + trail_gap
                        stop_candidate = (active["entry_price"] if active["peak"] < trail_gap_threshold
                                          else active["peak"] - trail_gap)
                    else:
                        stop_candidate = active["peak"] - trail_gap
                    stop = round_tick(stop_candidate, c["tick_size"], up=True)
                    step = (max(c["tick_size"], (active["target"] - distance - active["stop"]) / remaining)
                            if active.get("target") is not None else
                            max(c["tick_size"], trail_gap / 2))
                    if stop > active["stop"] + c["tick_size"] / 2 and stop - active["stop"] >= step - 1e-6:
                        price = round_tick(max(c["tick_size"], stop - max(2 * c["tick_size"], stop * 0.01)), c["tick_size"])
                        expected = {"order_type": "SL", "price": price, "trigger_price": stop}
                        # The UI must report the broker-confirmed stop, not an unacknowledged request.
                        active.update(modify=expected)
                        self.mutation("TRAIL", broker, active, "modify_order", variety="regular",
                                      order_id=active["protect_id"], **expected)
                        self.save("TRAIL_ACK")
            active["error"] = None
            self.error = None
            self.save("RECONCILED")

    def quantumedge_smart_trailing_stop(
        self, active: dict[str, Any], bars: Sequence[Candle], now: float,
    ) -> tuple[float | None, str]:
        try:
            entry = float(active["entry_price"])
            initial_stop = float(active["initial_stop"])
            peak = float(active["peak"])
            entry_at = float(active["entry_at"])
            tick_size = float(active["contract"]["tick_size"])
            quantity = int(active.get("filled") or active.get("quantity") or 0)
            trail_start_r = float(active.get("trail_start_r", 1.0))
        except (KeyError, TypeError, ValueError, OverflowError):
            return None, "R_MULTIPLE_FALLBACK"
        values = (entry, initial_stop, peak, entry_at, tick_size, trail_start_r)
        risk = entry - initial_stop
        if (not all(math.isfinite(value) for value in values) or not math.isfinite(risk)
                or risk <= 0 or tick_size <= 0 or quantity <= 0 or trail_start_r <= 0):
            return None, "R_MULTIPLE_FALLBACK"

        gain = peak - entry
        if gain < risk * trail_start_r:
            return None, "WAITING_FOR_1R"

        breakeven = entry + 2 * self.costs(entry, quantity) / quantity
        breakeven = min(breakeven, peak - 2 * tick_size)
        if gain < risk * (trail_start_r + 0.5):
            return max(entry, breakeven), "BREAKEVEN"

        first_full_bar = math.ceil(entry_at / 60) * 60
        recent = [
            bar for bar in bars
            if bar["at"] >= first_full_bar and day(bar["at"]) == day(now)
            and session(bar["at"]) and bar["at"] + 60 <= now
        ][-9:]
        if (len(recent) < 9 or any(right["at"] - left["at"] != 60
                                   for left, right in zip(recent, recent[1:]))
                or not 0 <= now - (recent[-1]["at"] + 60) <= 90):
            return None, "R_MULTIPLE_FALLBACK"
        for bar in recent:
            candle = (bar["open"], bar["high"], bar["low"], bar["close"])
            if (not all(math.isfinite(value) for value in candle) or bar["low"] <= 0
                    or bar["low"] > min(bar["open"], bar["close"])
                    or bar["high"] < max(bar["open"], bar["close"])):
                return None, "R_MULTIPLE_FALLBACK"
        true_ranges = [
            max(bar["high"] - bar["low"], abs(bar["high"] - previous["close"]),
                abs(bar["low"] - previous["close"]))
            for previous, bar in zip(recent, recent[1:])
        ]
        atr = fmean(true_ranges)
        if not math.isfinite(atr) or atr <= 0:
            return None, "R_MULTIPLE_FALLBACK"

        pivot_low = next((
            recent[index]["low"] for index in range(len(recent) - 2, max(1, len(recent) - 7), -1)
            if recent[index]["low"] < recent[index - 1]["low"]
            and recent[index]["low"] <= recent[index + 1]["low"]
        ), None)
        volatility_stop = peak - max(1.5 * atr, 0.75 * risk)
        structure_stop = pivot_low - 0.25 * atr if pivot_low is not None else volatility_stop
        profit_floor = entry + max(0.0, gain - risk * trail_start_r) * 0.25
        candidate = max(entry, profit_floor, min(volatility_stop, structure_stop))
        candidate = min(candidate, peak - 2 * tick_size)
        if not math.isfinite(candidate) or candidate <= 0:
            return None, "R_MULTIPLE_FALLBACK"
        return candidate, "SMART_ATR_STRUCTURE"

    def audit(self, kind, **payload):
        # Emergency square-off must continue even when the journal cannot be written.
        try:
            self.save(kind, **payload)
        except (sqlite3.Error, OSError, ValueError):
            logger.exception("AQTE emergency audit write failed; continuing broker square-off")

    def stop_entries(self):
        with self.lock:
            self.state.update(armed_day=None, automation_on=False, automation_wanted=False,
                              killed=True, flatten_pending=True)
            self.state["quantedge"]["enabled"] = False
            self.state["quantumedge"]["enabled"] = False
            self.state["expiryedge_ai"]["enabled"] = False
            self.expiryedge_off()
            self.waiting = None
            self.proposals.clear()
            self.kill_sent.clear()
            for active in self.active_trades():
                active["exit_requested"] = "EMERGENCY_STOP"
            self.audit("EMERGENCY_STOP", scope="TAGGED_ALGORITHM_POSITIONS_AND_ORDERS")
            try:
                self.emergency_flatten()
            except Exception as exc:
                self.error = f"Emergency square-off retrying: {type(exc).__name__}: {exc}"
                logger.exception("Tagged algorithm emergency square-off attempt failed; monitor will retry")
            return self.status()

    def emergency_flatten(self):
        """Cancel tagged algorithm orders and close only algorithm-owned quantity until flat.

        The owner's manual or other-app positions and orders are never cancelled, modified or exited.
        """
        with self.lock:
            if not self.state.get("flatten_pending"):
                return
            broker = self.broker()
            book = self.book(broker)
            orders = [o for o in book["orders"] if algo_order(o)]
            positions, working = book["owned"], book["working"]
            now = time.time()
            keep, problems = set(), []
            complete = {str(o["order_id"]) for o in orders if o["status"] == "COMPLETE"}
            fresh_fills = complete - self.kill_seen
            self.kill_seen |= complete
            for position in positions:
                quantity = int(position["quantity"])
                side = "SELL" if quantity > 0 else "BUY"
                exchange, symbol = position["exchange"], position["tradingsymbol"]
                key = f'{exchange}:{symbol}:{position["product"]}'
                same = [o for o in orders if o["exchange"] == exchange and o["tradingsymbol"] == symbol]
                exits = [o for o in same if o["status"] not in TERMINAL and o["transaction_type"] == side]
                if exchange not in KILL_EXCHANGES:
                    problems.append(f"{symbol}: {exchange} not supported; square off in Kite")
                    keep.update(str(o["order_id"]) for o in exits)
                    continue
                rejects = [o for o in same if o.get("tag") == KILL_TAG and o["status"] == "REJECTED"]
                if len(rejects) >= KILL_MAX_REJECTS:
                    problems.append(f"{symbol}: exit rejected {len(rejects)} times "
                                    f"({rejects[-1].get('status_message') or 'no reason'}); square off in Kite")
                    keep.update(str(o["order_id"]) for o in exits)
                    continue
                ltp = float(position.get("last_price") or 0)
                if not math.isfinite(ltp) or ltp <= 0:
                    problems.append(f"{symbol}: broker price unavailable; retrying")
                    keep.update(str(o["order_id"]) for o in exits)
                    continue
                # Positions can lag a just-completed fill; wait rather than risk a reverse position.
                if any(str(o["order_id"]) in fresh_fills and o["transaction_type"] == side for o in same):
                    self.kill_sent[key] = now
                price = kill_price(ltp, side)
                settling = now - self.kill_sent.get(key, 0) < KILL_SETTLE_SECONDS
                remaining = [int(o["quantity"]) - int(o.get("filled_quantity") or 0) for o in exits]
                if len(exits) == 1 and remaining[0] == abs(quantity):
                    order = exits[0]
                    keep.add(str(order["order_id"]))
                    if settling or (order["order_type"] == "LIMIT" and abs(float(order.get("price") or 0) - price) < 0.025):
                        continue
                    self.audit("EMERGENCY_EXIT_REPRICE_INTENT", order_id=str(order["order_id"]), symbol=symbol, price=price)
                    try:
                        broker.modify_order(variety=order.get("variety") or "regular", order_id=order["order_id"],
                                            order_type="LIMIT", price=price, trigger_price=0)
                    except Exception as exc:
                        problems.append(f"{symbol}: reprice failed ({type(exc).__name__}); retrying")
                        logger.exception("AQTE emergency reprice failed for %s", symbol)
                    self.kill_sent[key] = now
                elif not exits and not settling:
                    self.audit("EMERGENCY_EXIT_INTENT", symbol=symbol, side=side, quantity=abs(quantity), price=price)
                    try:
                        broker.place_order(variety="regular", exchange=exchange, tradingsymbol=symbol,
                                           transaction_type=side, quantity=abs(quantity), product=position["product"],
                                           order_type="LIMIT", price=price, validity="DAY", tag=KILL_TAG)
                    except Exception as exc:
                        problems.append(f"{symbol}: exit order failed ({type(exc).__name__}); retrying")
                        logger.exception("AQTE emergency exit failed for %s", symbol)
                    self.kill_sent[key] = now
            for order in working:
                if str(order["order_id"]) in keep:
                    continue
                self.audit("EMERGENCY_CANCEL_INTENT", order_id=str(order["order_id"]), symbol=order["tradingsymbol"])
                try:
                    broker.cancel_order(variety=order.get("variety") or "regular", order_id=order["order_id"])
                except Exception as exc:
                    problems.append(f'{order["tradingsymbol"]}: cancel failed ({type(exc).__name__}); retrying')
                    logger.exception("AQTE emergency cancel failed for order %s", order["order_id"])
            if not positions and not working:
                self.finish_emergency(orders)
                return
            self.error = "; ".join(problems) or "Emergency square-off in progress; verify in Kite"

    def finish_emergency(self, orders):
        executions = []
        for active in self.active_trades():
            entry = next((o for o in orders if o.get("tag") == active["id"] + "E"), None)
            if entry and entry.get("order_id") is not None:
                active["entry_id"] = str(entry["order_id"])
            filled = int(entry["filled_quantity"]) if entry else int(active.get("filled") or 0)
            if filled:
                entry_price = float(entry["average_price"]) if entry and float(entry.get("average_price") or 0) > 0 \
                    else float(active.get("entry_price") or 0)
                sells = [o for o in orders if o["tradingsymbol"] == active["contract"]["trading_symbol"] and
                         o["transaction_type"] == "SELL" and int(o.get("filled_quantity") or 0) > 0 and
                         o.get("tag") in (active["id"] + "S", KILL_TAG)]
                sold = sum(int(o["filled_quantity"]) for o in sells)
                exit_price = round(sum(float(o["average_price"]) * int(o["filled_quantity"]) for o in sells) / sold, 2) \
                    if sold else None
                net = round((exit_price - entry_price) * filled - self.costs(entry_price, filled) -
                            self.costs(exit_price, filled), 2) if exit_price else 0.0
                self.state["trades"].append({**active, "filled": filled, "entry_price": entry_price,
                                             "exit_at": time.time(), "exit_price": exit_price,
                                             "exit_reason": "EMERGENCY_STOP", "net_pnl": net,
                                             "exit_unverified": exit_price is None})
                executions.append(self.state["trades"][-1])
            else:
                executions.append({**active, "state": "UNVERIFIED",
                                   "broker_status": entry["status"] if entry else None,
                                   "status_message": entry.get("status_message")
                                   if entry else "Broker outcome not recorded"})
        self.state["active"] = None
        self.state["quantumedge_positions"] = []
        self.state["flatten_pending"] = False
        self.kill_sent.clear()
        self.error = None
        note = "Kite reports no open AQTE positions or AQTE orders; owner trades untouched"
        if len(executions) == 1:
            self.audit("EMERGENCY_FLAT", execution=executions[0], note=note)
        else:
            for execution in executions:
                self.audit("EMERGENCY_FLAT_TRADE", execution=execution)
            self.audit("EMERGENCY_FLAT", note=note,
                       trade_ids=[execution.get("id") for execution in executions])

    def reset_emergency(self):
        with self.lock:
            if not self.ready:
                raise LiveBlocked("Live journal is unavailable")
            if not self.state["killed"]:
                raise LiveBlocked("Emergency stop is not latched")
            if self.state.get("flatten_pending") or self.active_trades():
                raise LiveBlocked("Emergency square-off still in progress; wait until Kite shows no open AQTE positions or AQTE orders")
            self.state.update(killed=False, armed_day=None, automation_on=False, automation_wanted=False)
            self.state["quantedge"]["enabled"] = False
            self.state["quantumedge"]["enabled"] = False
            self.expiryedge_off()
            self.expiryedge_error = None
            self.error = None
            self.waiting = None
            self.save("EMERGENCY_RESET", note="Operator reviewed; automation remains OFF")
            return self.status()

    def fault_stop(self, message):
        with self.lock:
            # Monitor retries every ~2s; journal only new faults or an actual disarm.
            changed = message != self.error or self.state["armed_day"] is not None or bool(
                self.state.get("automation_on"))
            self.error = message
            self.state["armed_day"] = None
            self.state["automation_on"] = False
            self.state["quantedge"]["enabled"] = False
            self.state["quantumedge"]["enabled"] = False
            self.state["expiryedge_ai"]["enabled"] = False
            # A standing ON request re-arms through a fresh preflight after the retry delay.
            self.next_activation = time.time() + ACTIVATION_RETRY_SECONDS
            if self.ready and changed:
                try:
                    self.save("AUTOMATION_FAULT_STOPPED", error=message[:500])
                except (sqlite3.Error, OSError, ValueError):
                    logger.exception("Could not persist automation fault stop")

    def wake(self):
        loop = self.loop
        if loop is not None and not loop.is_closed():
            loop.call_soon_threadsafe(self.wake_event.set)

    def broker_update(self, update):
        active = self.state.get("active") or {}
        order_id = str(update.get("order_id") or "")
        if not algo_order(update) and order_id not in (active.get("entry_id"), active.get("protect_id")):
            return
        if not order_id:
            logger.warning("AQTE ignored broker order update without an order ID")
            self.metrics.increment("broker_updates_invalid")
            return
        status = str(update.get("status") or "UNKNOWN").strip().upper()
        active_contract = active.get("contract") or {}
        from services.engine_events import get_engine_event_service
        get_engine_event_service().publish_threadsafe(
            "ZERODHA_ORDER_STATUS",
            f"AQTE Zerodha order status: {status.replace('_', ' ').lower()}",
            instrument=update.get("tradingsymbol") or active_contract.get("trading_symbol") or active.get("symbol"),
            severity="success" if status == "COMPLETE" else "warning" if status in ("CANCELLED", "REJECTED") else "info",
            source="aqte_live",
            idempotency_key=(
                f"aqte-order:{order_id}:{status}:{update.get('filled_quantity')}:"
                f"{update.get('pending_quantity')}:{update.get('average_price')}"
            ),
        )
        record = {key: update.get(key) for key in ("status", "filled_quantity", "pending_quantity", "average_price")}
        record.update(order_id=order_id, received_at=time.time())
        with self.update_lock:
            self.broker_updates.append(record)
        self.metrics.increment("broker_order_updates")
        self.order_dirty.set()
        self.wake()

    def prepare_session(self):
        now = time.time()
        dt = datetime.fromtimestamp(now, IST)
        from config.nse_holidays import is_holiday
        if not self.ready or self.state["active"] or self.state["killed"] or not self.settings().aqte_live_enabled or (
            self.prepared_day == day(now) or now < self.prepare_after or dt.weekday() >= 5 or
            is_holiday(day(now)) or not 8 * 60 + 45 <= dt.hour * 60 + dt.minute < 9 * 60 + 15
        ):
            return
        self.prepare_after = now + 300
        try:
            with self.metrics.measure("preparation.broker_preflight"):
                self.preflight()
            self.prepared_day, self.prepare_error = day(now), None
        except LiveBlocked as exc:
            self.prepare_error = str(exc)
            logger.warning("AQTE pre-market broker preparation blocked: %s", exc)
            self.save("PREPARATION_BLOCKED", reason=str(exc))

    def record_opportunities(self, snapshot, failure=None):
        now = time.time()
        present = set()
        blocks = (self.entry_scan or {}).get("blocks", {})
        for symbol, original in snapshot["data"].items():
            candidates = [("swing", self.enabled_setup(self.state["daily_controls"][symbol], original))]
            scalp = original.get("scalp")
            if scalp:
                candidates.append(("scalp", {**original, **scalp}))
            if isinstance(original.get("morning"), dict):
                candidates.append(("morning", {**original["morning"], "engines": original.get("engines") or [],
                                               "orchestration": original.get("orchestration")}))
            for style, signal in candidates:
                if signal.get("decision") not in ("BUY CE", "BUY PE") or not signal.get("entry"):
                    continue
                key = self.setup_key(symbol, signal)
                present.add(key)
                active = self.state.get("active") or {}
                if key in self.state["used"]:
                    state = "SUBMISSION_UNKNOWN" if active.get("setup_key") == key and (
                        active.get("state") == "ENTRY_UNKNOWN") else "ACCEPTED"
                    reason = "Persisted submission intent; broker fills are reconciled separately"
                else:
                    control = self.state["daily_controls"][symbol]
                    reason = failure or self.waiting or self.error
                    if not reason and not self.state.get("automation_on"):
                        reason = "Owner automation OFF or session not armed"
                    if not reason and self.state.get("active"):
                        reason = "One AQTE order/position already active"
                    if not reason and style != "morning" and control["style"] not in (style, "both"):
                        reason = f"{style} style is not enabled"
                    if not reason:
                        reason = self.entry_check(symbol, signal)[0]
                    if not reason:
                        reason = blocks.get(symbol) or "Another opportunity ranked higher"
                    state = "MISSED" if reason.startswith(("Not attempted:", "Another opportunity")) else "REJECTED"
                previous = self.opportunities.get(key)
                if previous and (previous["state"], previous["reason"]) == (state, reason):
                    continue
                if previous and previous["state"] == "ACCEPTED" and state == "ACCEPTED":
                    continue
                record = dict(key=key, symbol=symbol, style=style, strategy=signal.get("strategy"),
                              state=state, reason=reason, at=now, first_at=previous["first_at"] if previous else now,
                              signal_at=signal.get("at"), score=signal.get("confidence"),
                              reward_risk=signal["entry"].get("reward_risk"), expected_value=None,
                              expected_value_reason="No validated/calibrated probability model",
                              broker_order_id=active.get("entry_id") if active.get("setup_key") == key else None)
                self.save("OPPORTUNITY", record=record)
                self.opportunities[key] = record
                self.metrics.increment(f"opportunities.{state.lower()}")
        for key, previous in list(self.opportunities.items()):
            if key not in present and previous["state"] in ("REJECTED", "MISSED"):
                record = {**previous, "state": "EXPIRED", "at": now,
                          "reason": f"Signal expired or no longer qualified; last decision: {previous['reason']}"}
                self.save("OPPORTUNITY", record=record)
                self.opportunities[key] = record
                self.metrics.increment("opportunities.expired")
        while len(self.opportunities) > 512:
            self.opportunities.pop(next(iter(self.opportunities)))

    def scan_entries(self):
        with self.lock:
            snapshot = self.service().snapshot()
            try:
                self.automated_entry()
            except LiveBlocked as exc:
                self.record_opportunities(snapshot, str(exc))
                raise
            self.record_opportunities(snapshot)

    def diagnostics(self):
        with self.lock, self.update_lock:
            status = self.status()
            active = self.state.get("active")
            fields = ("id", "symbol", "state", "entry_id", "protect_id", "quantity", "filled", "entry_price",
                      "entry_at", "entry_ack_at", "signal_at", "stop", "target", "error",
                      "broker_status", "broker_filled_quantity")
            return dict(
                ready=self.ready, armed_day=self.state["armed_day"], automation_on=self.state["automation_on"],
                automation_wanted=self.state["automation_wanted"], waiting=self.waiting, error=self.error,
                prepared_day=self.prepared_day, preparation_error=self.prepare_error,
                ranking=status["ranking"], entry_blocks=status["entry_blocks"],
                entry_plans=status["entry_plans"], limits=status["limits"],
                daily_counts=status["daily_counts"], daily_controls=copy.deepcopy(self.state["daily_controls"]),
                preflight_at=self.check["at"] if self.check else None,
                broker_write_permissions="Broker validates permissions at submission; not inferred from login",
                active={key: active.get(key) for key in fields} if active else None,
                broker_updates=list(self.broker_updates),
                opportunities=sorted(self.opportunities.values(), key=lambda row: row["at"], reverse=True)[:100],
                measurements=self.metrics.snapshot())

    def measured(self, stage, method):
        with self.metrics.measure(stage):
            return method()

    async def monitor(self):
        next_reconcile = 0.0
        while not self.stop_event.is_set():
            self.wake_event.clear()
            try:
                if self.state.get("flatten_pending"):
                    await asyncio.to_thread(self.emergency_flatten)
                    next_reconcile = time.monotonic() + 2
                else:
                    if self.order_dirty.is_set() or time.monotonic() >= next_reconcile:
                        self.order_dirty.clear()
                        await asyncio.to_thread(self.measured, "execution.reconcile", self.reconcile)
                        next_reconcile = time.monotonic() + 2
                    await asyncio.to_thread(self.prepare_session)
                    await asyncio.to_thread(self.measured, "quantumedge.scan", self.scan_quantumedge)
            except Exception as exc:
                logger.exception("AQTE live reconciliation requires attention; inspect broker terminal")
                await asyncio.to_thread(self.fault_stop, f"{type(exc).__name__}: {exc}")
            try:
                await asyncio.wait_for(self.wake_event.wait(), timeout=max(.01, next_reconcile - time.monotonic()))
            except asyncio.TimeoutError:
                pass

    async def start(self):
        await asyncio.to_thread(self.initialize)
        await asyncio.to_thread(self.quantumedge.ml.load)
        self.stop_event.clear()
        self.loop = asyncio.get_running_loop()
        self.service().listener = self.wake
        self.task = asyncio.create_task(self.monitor(), name="aqte-live-reconciliation")

    def disarm_shutdown(self):
        with self.lock:
            self.state["armed_day"] = None
            self.state["automation_on"] = False
            self.state["quantedge"]["enabled"] = False
            if self.ready:
                self.save("SHUTDOWN_DISARMED")

    async def stop(self):
        self.stop_event.set()
        self.wake_event.set()
        self.service().listener = None
        if self.task:
            await self.task
        try:
            await asyncio.to_thread(self.disarm_shutdown)
        finally:
            self.release_owner()


_live = None


def get_live_service():
    global _live
    if _live is None:
        _live = AQTELiveService()
    return _live
