"""Zerodha KiteTicker market feed service."""
import asyncio
import logging
import threading
import time as time_module
from datetime import datetime, time
from typing import Dict, Any, Optional, TYPE_CHECKING
from queue import Empty, Full, Queue
import pytz

if TYPE_CHECKING:  # annotation-only import; runtime imports stay lazy
    from kiteconnect import KiteTicker

from config import get_settings
from services.cache import CacheService
from services.websocket_manager import ConnectionManager
from services.pcr_service import get_pcr_service
from services.feed_watchdog import feed_watchdog
from services.auth_state_machine import auth_state_manager
from services.market_session_controller import market_session, MarketPhase
from config.market_session import get_market_session
from config.nse_holidays import is_holiday

settings = get_settings()
logger = logging.getLogger(__name__)


def reload_settings():
    """Re-read .env, bypassing the lru_cache on get_settings().

    Zerodha access tokens are rewritten into .env after login, so any cached
    Settings snapshot taken at import time holds an empty/expired token.
    """
    global settings
    get_settings.cache_clear()
    settings = get_settings()
    return settings


# Load market session configuration (from environment, not hardcoded)
market_config = get_market_session()

# Indian timezone
IST = pytz.timezone(market_config.TIMEZONE)

# Market hours (IST) - Loaded from configuration
PRE_OPEN_START = market_config.PRE_OPEN_START
PRE_OPEN_END = market_config.PRE_OPEN_END
MARKET_OPEN = market_config.MARKET_OPEN
MARKET_CLOSE = market_config.MARKET_CLOSE


# Track whether Zerodha is actively sending tick data.
# When True, get_market_status() will override "CLOSED" → "LIVE"
# during normal market hours (8:55-15:35 IST) so a wrong holiday entry
# or timezone glitch can never block live data from reaching the UI.
_zerodha_ticks_active: bool = False
_zerodha_last_tick_time: float = 0.0


def get_market_status() -> str:
    """Get current market status with detailed phases.
    
    Returns:
        - PRE_OPEN: Pre-open session (9:00-9:07 AM) - auction matching
        - FREEZE: Price discovery freeze (9:07-9:15 AM) - no new ticks
        - LIVE: Live market trading (9:15 AM - 3:30 PM)
        - CLOSED: Market closed (after 3:30 PM, weekends, holidays)
    
    If Zerodha is actively sending ticks during market hours,
    this function trusts the exchange over local holiday/weekend config.
    """
    global _zerodha_ticks_active, _zerodha_last_tick_time

    now = datetime.now(IST)
    current_time = now.time()

    # If the exchange is clearly sending fresh ticks during market hours,
    # trust the live feed even when a holiday/weekend calendar is stale.
    in_market_window = time(8, 55) <= current_time <= time(15, 35)
    ticks_recent = (time_module.time() - _zerodha_last_tick_time) < 120
    if in_market_window and _zerodha_ticks_active and ticks_recent:
        if PRE_OPEN_START <= current_time < MARKET_OPEN:
            return "PRE_OPEN"
        if MARKET_OPEN <= current_time <= MARKET_CLOSE:
            return "LIVE"

    phase = market_session.get_current_phase(now)
    if phase == MarketPhase.PRE_OPEN:
        return "PRE_OPEN"
    if phase == MarketPhase.AUCTION_FREEZE:
        return "FREEZE"
    if phase == MarketPhase.LIVE:
        return "LIVE"

    # Fallback to the configured calendar only when the session controller
    # says the market is closed and there are no recent live ticks.
    date_str = now.strftime("%Y-%m-%d")
    if now.weekday() in market_config.WEEKEND_DAYS or is_holiday(date_str):
        return "CLOSED"

    if PRE_OPEN_START <= current_time < PRE_OPEN_END:
        return "PRE_OPEN"
    if PRE_OPEN_END <= current_time < MARKET_OPEN:
        return "FREEZE"
    if MARKET_OPEN <= current_time <= MARKET_CLOSE:
        return "LIVE"
    return "CLOSED"


def is_market_open() -> bool:
    """Check if market phase is active (includes PRE_OPEN and FREEZE).
    
    Returns True during:
    - PRE_OPEN (9:00-9:07 AM) - auction matching phase
    - FREEZE (9:07-9:15 AM) - price discovery (ticks received but not broadcast)
    - LIVE (9:15-15:30) - normal trading
    
    Returns False during:
    - CLOSED (after 3:30 PM, weekends, holidays)
    
    This ensures we maintain WebSocket connection and receive ticks,
    but control when they're broadcast to frontend.
    """
    status = get_market_status()
    return status in ("PRE_OPEN", "FREEZE", "LIVE")


# Instrument token to symbol mapping
TOKEN_SYMBOL_MAP = {
    settings.nifty_token: "NIFTY",
    settings.banknifty_token: "BANKNIFTY", 
    settings.sensex_token: "SENSEX",
    256170: "INDIAVIX"  # India VIX (IVIX) - NSE ticker
}

# Previous close prices - ONLY from live Zerodha tick data
PREV_CLOSE = {}

# Previous day OHLC - fetched via historical_data API for CRT calculations
PREV_DAY_OHLC: Dict[str, Dict[str, float]] = {}  # {"NIFTY": {"high": ..., "low": ..., "close": ..., "open": ...}}

# Quote volumes - Preserved for indices (since tick volume_traded is 0 for indices)
QUOTE_VOLUMES = {}

# Current-month futures token -> index symbol (resolved dynamically at connect;
# feeds live futures volume/OI into index ticks and the Big Player Radar)
FUT_TOKEN_MAP: Dict[int, str] = {}

REST_WS_RECOVERY_SECONDS = 30


class MarketFeedService:
    """Service to handle Zerodha KiteTicker market data feed."""
    
    def __init__(self, cache: CacheService, ws_manager: ConnectionManager):
        self.cache = cache
        self.ws_manager = ws_manager
        self.kws: Optional["KiteTicker"] = None
        self.running = False
        self._is_connected: bool = False  # Track connection state
        self.last_prices: Dict[str, float] = {}
        self.last_oi: Dict[str, int] = {}  # Track last OI for change calculation
        self.last_update_time: Dict[str, float] = {}  # Track last update time per symbol
        self._tick_lock = threading.Lock()  # Protects last_prices/last_update_time across threads
        self._tick_queue: Queue = Queue(maxsize=20_000)
        # ── Multi-timeframe candle builders ─────────────────────────────────
        # Accumulates live ticks into proper OHLCV candles at 3m, 5m, 15m.
        # 5m → analysis_candles:{symbol}   (existing, used by many services)
        # 3m → analysis_candles_3m:{symbol}
        # 15m → analysis_candles_15m:{symbol}
        self._candle_builders: Dict[str, Dict] = {}     # 5m (legacy key)
        self._candle_builders_3m: Dict[str, Dict] = {}  # 3m
        self._candle_builders_15m: Dict[str, Dict] = {} # 15m
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._consecutive_403_errors: int = 0  # Track repeated 403 errors
        self._last_connection_attempt: Optional[datetime] = None  # Track last retry
        # Per-symbol semaphores: NIFTY/BANKNIFTY/SENSEX analyse concurrently (was 1 global → dropped 2 of 3)
        self._analysis_semaphores: Dict[str, asyncio.Semaphore] = {}
        self._retry_delay: int = 5  # Start with 5 seconds, exponential backoff
        self._using_rest_fallback: bool = False  # Flag for REST API fallback mode
        self._ws_recovery_after: Optional[float] = None  # Monotonic deadline for leaving REST fallback
        self._feed_loop_active: bool = False  # Guards against duplicate start() loops
        self._prepare_task = None
        self._prepare_request = None
        self._connection_generation = 0
    
    @property
    def is_connected(self) -> bool:
        """Check if WebSocket is connected and receiving data.
        
        Returns True only if:
        1. KiteTicker instance exists
        2. Running flag is True
        3. Not using REST fallback
        4. Has received at least one tick in the last 60 seconds
        """
        if not self.kws or not self.running or self._using_rest_fallback:
            return False
        
        # Check if we've received recent data
        if not self.last_update_time:
            return False
        
        current_time = time_module.time()
        most_recent_update = max(self.last_update_time.values()) if self.last_update_time else 0
        
        # Consider connected if we got data in the last 60 seconds
        return (current_time - most_recent_update) < 60
    
    def get_connection_health(self) -> dict:
        """Get detailed connection health status for diagnostics.
        
        Returns dict with:
        - is_connected: bool
        - has_kws: bool (KiteTicker instance exists)
        - is_running: bool
        - using_rest_fallback: bool
        - last_tick_age_seconds: float
        - symbols_with_data: list
        - symbols_without_data: list
        """
        current_time = time_module.time()
        
        symbols_with_data = []
        symbols_without_data = []
        
        for symbol in TOKEN_SYMBOL_MAP.values():
            if symbol in self.last_update_time:
                age = current_time - self.last_update_time[symbol]
                if age < 60:
                    symbols_with_data.append(symbol)
                else:
                    symbols_without_data.append(symbol)
            else:
                symbols_without_data.append(symbol)
        
        most_recent = max(self.last_update_time.values()) if self.last_update_time else 0
        last_tick_age = current_time - most_recent if most_recent else None
        
        return {
            "is_connected": self.is_connected,
            "has_kws": bool(self.kws),
            "is_running": self.running,
            "using_rest_fallback": self._using_rest_fallback,
            "last_tick_age_seconds": last_tick_age,
            "symbols_with_data": symbols_with_data,
            "symbols_without_data": symbols_without_data,
            "consecutive_403_errors": self._consecutive_403_errors,
            "is_authenticated": auth_state_manager.is_authenticated
        }
    
    async def _update_candle_generic(
        self,
        symbol: str,
        price: float,
        volume: int,
        oi: int,
        ts: datetime,
        interval_minutes: int,
        builders: Dict[str, Dict],
        cache_key_prefix: str,
        max_candles: int = 200,
    ) -> None:
        """
        Generic candle builder for any timeframe.
        `interval_minutes`: 3, 5, or 15.
        `builders`: the per-symbol state dict for this timeframe.
        `cache_key_prefix`: e.g. 'analysis_candles' or 'analysis_candles_3m'.
        """
        import json as _json

        minute_bucket = (ts.minute // interval_minutes) * interval_minutes
        candle_ts = ts.replace(minute=minute_bucket, second=0, microsecond=0).isoformat()

        state = builders.get(symbol)

        if state is None or state["ts"] != candle_ts:
            # New candle window — flush old one
            if state is not None:
                finished = {
                    "timestamp":  state["ts"],
                    "open":       state["open"],
                    "high":       state["high"],
                    "low":        state["low"],
                    "close":      state["close"],
                    "volume":     max(0, state["vol_close"] - state["vol_open"]),
                    "oi":         state["oi"],
                    "oi_prev":    state["oi_open"],
                }
                candle_key = f"{cache_key_prefix}:{symbol}"
                await self.cache.lpush(candle_key, _json.dumps(finished))
                await self.cache.ltrim(candle_key, 0, max_candles - 1)

            builders[symbol] = {
                "ts":       candle_ts,
                "open":     price,
                "high":     price,
                "low":      price,
                "close":    price,
                "oi":       oi,
                "oi_open":  oi,
                "vol_open": volume,
                "vol_close": volume,
            }
        else:
            state["high"]      = max(state["high"], price)
            state["low"]       = min(state["low"],  price)
            state["close"]     = price
            state["oi"]        = oi
            state["vol_close"] = volume
            if state["oi_open"] == 0 and oi > 0:
                state["oi_open"] = oi

        # Push live (in-progress) candle to cache
        state = builders[symbol]
        live_candle = {
            "timestamp":  state["ts"],
            "open":       state["open"],
            "high":       state["high"],
            "low":        state["low"],
            "close":      state["close"],
            "volume":     max(0, state["vol_close"] - state["vol_open"]),
            "oi":         state["oi"],
            "oi_prev":    state["oi_open"],
            "_live":      True,
        }
        await self.cache.set(f"{cache_key_prefix}_live:{symbol}", live_candle, expire=30)

    async def _update_5min_candle(self, symbol: str, price: float, volume: int, oi: int, ts: datetime) -> None:
        """
        Aggregate every live tick into a 5-minute OHLCV+OI candle.
        When the current 5-minute slot closes, push the finished candle to
        analysis_candles:{symbol} (newest-first list, max 200 candles).
        """
        await self._update_candle_generic(
            symbol, price, volume, oi, ts,
            interval_minutes=5,
            builders=self._candle_builders,
            cache_key_prefix="analysis_candles",
        )

    async def _update_all_timeframe_candles(self, symbol: str, price: float, volume: int, oi: int, ts: datetime) -> None:
        """Build 3m + 15m candles alongside the existing 5m."""
        await self._update_candle_generic(
            symbol, price, volume, oi, ts,
            interval_minutes=3,
            builders=self._candle_builders_3m,
            cache_key_prefix="analysis_candles_3m",
        )
        await self._update_candle_generic(
            symbol, price, volume, oi, ts,
            interval_minutes=15,
            builders=self._candle_builders_15m,
            cache_key_prefix="analysis_candles_15m",
        )

    def _normalize_tick(self, tick: Dict[str, Any]) -> Dict[str, Any]:
        """Normalize Zerodha tick data to our format."""
        token = tick.get("instrument_token")
        symbol = TOKEN_SYMBOL_MAP.get(token, "UNKNOWN")
        ltp = tick.get("last_price", 0)
        # Use ohlc.close from tick data (actual previous day close) instead of hardcoded values
        prev_close = tick.get("ohlc", {}).get("close") or PREV_CLOSE.get(symbol, ltp)
        change = ltp - prev_close
        change_percent = (change / prev_close * 100) if prev_close else 0
        
        # Determine trend
        if change > 0:
            trend = "bullish"
        elif change < 0:
            trend = "bearish"
        else:
            trend = "neutral"
        
        # Get tick volume (usually 0 for indices)
        tick_volume = tick.get("volume_traded", 0)
        
        # 🔥 FIX: For indices, use preserved quote volume if tick volume is 0
        volume = tick_volume
        if tick_volume == 0 and symbol in ["NIFTY", "BANKNIFTY", "SENSEX"]:
            # Use quote volume from cache (set during startup/refresh)
            volume = QUOTE_VOLUMES.get(symbol, 0)
        
        # 🔥 CRITICAL: Extract previous day OHLC for CRT/pivot calculations
        # KiteTicker does NOT send prev_day_high/low — must use PREV_DAY_OHLC
        # fetched via historical_data API on connect
        prev_day_ohlc = PREV_DAY_OHLC.get(symbol, {})
        prev_day_high = prev_day_ohlc.get("high")
        prev_day_low = prev_day_ohlc.get("low")
        prev_day_close = prev_day_ohlc.get("close") or tick.get("ohlc", {}).get("close", prev_close)
        
        return {
            "symbol": symbol,
            "price": round(ltp, 2),
            "change": round(change, 2),
            "changePercent": round(change_percent, 2),
            "high": round(tick.get("ohlc", {}).get("high", ltp), 2),
            "low": round(tick.get("ohlc", {}).get("low", ltp), 2),
            "open": round(tick.get("ohlc", {}).get("open", ltp), 2),
            "close": round(tick.get("ohlc", {}).get("close", prev_close), 2),
            "volume": volume,  # ✅ Uses quote volume for indices
            "oi": tick.get("oi", 0),
            "pcr": 0.0,      # Will be updated by PCR service
            "callOI": 0,     # Will be updated by PCR service
            "putOI": 0,      # Will be updated by PCR service
            "trend": trend,
            "timestamp": datetime.now(IST).isoformat(),
            "status": get_market_status(),  # PRE_OPEN, LIVE, or CLOSED
            # 🔥 Previous day data for pivot calculations
            "prev_day_high": round(prev_day_high, 2) if prev_day_high else None,
            "prev_day_low": round(prev_day_low, 2) if prev_day_low else None,
            "prev_day_close": round(prev_day_close, 2) if prev_day_close else None,
            # 🔥 Preserve raw depth for order flow analysis (stripped before broadcast)
            "_raw_depth": tick.get("depth", {}),
            "_raw_bid": tick.get("last_price", 0) - (tick.get("depth", {}).get("buy", [{}])[0].get("price", 0) if tick.get("depth", {}).get("buy") else 0),
        }
    
    def _resolve_futures_tokens(self, kite=None) -> None:
        """Resolve current-month futures tokens dynamically (self-healing).

        Configured .env tokens go stale after monthly expiry — ContractManager
        always returns the live near-month contract. Falls back to configured
        tokens if resolution fails.
        """
        try:
            if kite is None:
                from kiteconnect import KiteConnect
                from config import get_settings
                fresh = get_settings()
                kite = KiteConnect(api_key=fresh.zerodha_api_key)
                kite.set_access_token(fresh.zerodha_access_token)
            from services.contract_manager import ContractManager
            manager = ContractManager(kite)
            mapping: Dict[int, str] = {}
            for symbol in ("NIFTY", "BANKNIFTY", "SENSEX"):
                token = manager.get_current_contract_token(symbol)
                if token:
                    mapping[int(token)] = symbol
            if mapping:
                FUT_TOKEN_MAP.clear()
                FUT_TOKEN_MAP.update(mapping)
                print(f"🐘 Futures map: { {v: k for k, v in FUT_TOKEN_MAP.items()} }")
                return
            print("⚠️ ContractManager returned no futures tokens")
        except Exception as e:
            print(f"⚠️ Dynamic futures token resolution failed: {e}")
        # Fallback: configured tokens (may be stale after monthly rotation)
        if not FUT_TOKEN_MAP:
            from config import get_settings
            fresh = get_settings()
            for tok, sym in (
                (fresh.nifty_fut_token, "NIFTY"),
                (fresh.banknifty_fut_token, "BANKNIFTY"),
                (fresh.sensex_fut_token, "SENSEX"),
            ):
                if tok:
                    FUT_TOKEN_MAP[int(tok)] = sym
            print(f"⚠️ Using configured futures tokens (verify monthly): {FUT_TOKEN_MAP}")

    def _handle_futures_tick(self, symbol: str, tick: Dict[str, Any]) -> None:
        """Process a futures tick: live index volume + Big Player Radar feed.

        Futures ticks are NOT broadcast as market symbols — they only supply
        real per-tick cumulative volume/OI that index spot ticks lack.
        """
        try:
            price = float(tick.get("last_price") or 0)
            cum_vol = float(tick.get("volume_traded") or 0)
            oi = float(tick.get("oi") or 0)
            if cum_vol > 0:
                # Live futures volume — picked up by _normalize_tick for index ticks/candles
                QUOTE_VOLUMES[symbol] = int(cum_vol)
            from services.fii_dii_realtime_ai import fii_dii_realtime_ai_engine
            fii_dii_realtime_ai_engine.ingest_futures_tick(symbol, price, cum_vol, oi)
        except Exception:
            pass
        try:
            from services.order_flow_engine import order_flow_engine
            order_flow_engine.ingest_futures(symbol, int(tick.get("instrument_token") or 0), tick)
        except Exception as error:
            print(f"?? Order flow ingest error: {error}")

    def _on_order_update(self, ws, update):
        from services.aqte_live import get_live_service
        get_live_service().broker_update(update)

    def _on_ticks(self, ws, ticks):
        from services.aqte_service import get_aqte_service
        with get_aqte_service().metrics.measure("feed.dispatch"):
            self._dispatch_ticks(ws, ticks)

    def _dispatch_ticks(self, ws, ticks):
        """Callback when ticks are received (runs in KiteTicker thread)."""
        global _zerodha_ticks_active, _zerodha_last_tick_time
        # Mark that Zerodha is actively sending data
        _zerodha_ticks_active = True
        _zerodha_last_tick_time = time_module.time()
        
        for tick in ticks:
            try:
                from services.aqte_service import localize_wire_times
                localize_wire_times(tick)
                # 🐘 Futures ticks: live volume/OI feed for radar — not broadcast
                fut_symbol = FUT_TOKEN_MAP.get(tick.get("instrument_token"))
                if fut_symbol:
                    from services.aqte_service import get_aqte_service
                    get_aqte_service().enqueue(fut_symbol, "future", tick)
                    self._handle_futures_tick(fut_symbol, tick)
                    continue
                from services.aqte_service import get_aqte_service
                if get_aqte_service().option_tick(tick):
                    continue
                if tick.get("instrument_token") not in TOKEN_SYMBOL_MAP:
                    continue

                data = self._normalize_tick(tick)
                symbol = data["symbol"]
                get_aqte_service().enqueue(symbol, "spot", tick)
                with self._tick_lock:
                    live_symbols = getattr(self, "_event_live_symbols", None)
                    if live_symbols is None:
                        live_symbols = self._event_live_symbols = set()
                    first_live_tick = symbol not in live_symbols
                    live_symbols.add(symbol)
                if first_live_tick:
                    from services.engine_events import get_engine_event_service
                    get_engine_event_service().publish_threadsafe(
                        "INDEX_LIVE_DATA", f"{symbol} live market data received",
                        instrument=symbol, severity="success", source="market_feed",
                        idempotency_key=f"feed-tick:{self._connection_generation}:{symbol}",
                    )
                from services.order_flow_engine import order_flow_engine
                order_flow_engine.ingest_spot(symbol, float(data.get("price") or 0))
                
                # 🔥 CRITICAL: Notify watchdog of tick received
                feed_watchdog.on_tick(symbol)
                
                # 🟢 Mark auth as successful (token is working)
                auth_state_manager.mark_api_success()
                
                # Log first tick received for each symbol
                with self._tick_lock:
                    first_tick = symbol not in self.last_prices
                if first_tick:
                    print(f"🟢 First tick received for {symbol}: Price={data['price']}, Change={data['changePercent']}%")
                
                # 🔥 CRITICAL FIX: Process ALL ticks during market hours
                market_status = get_market_status()
                data["status"] = market_status  # Ensure tick carries correct status
                
                # ⚡ INTELLIGENT RATE LIMITING: Allow bursts during critical transitions
                current_time = time_module.time()
                with self._tick_lock:
                    last_update = self.last_update_time.get(symbol, 0)
                time_since_last_update = current_time - last_update
                
                # Detect status changes (PRE_OPEN → FREEZE → LIVE transition)
                last_status = getattr(self, f'_last_status_{symbol}', None)
                status_changed = last_status != market_status
                if status_changed:
                    setattr(self, f'_last_status_{symbol}', market_status)
                    print(f"🔄 MARKET STATUS CHANGE: {symbol} {last_status} → {market_status}")
                
                # Rate limit: price changed OR 0.5 second elapsed OR status changed
                with self._tick_lock:
                    price_changed = self.last_prices.get(symbol) != data["price"]
                should_update = price_changed or time_since_last_update >= 0.5 or status_changed
                
                if should_update:
                    with self._tick_lock:
                        self.last_prices[symbol] = data["price"]
                        self.last_update_time[symbol] = current_time
                    
                    try:
                        self._tick_queue.put_nowait(data)
                    except Full:
                        # This queue is dashboard delivery only; AQTE's loss-aware queue received the raw tick above.
                        try:
                            self._tick_queue.get_nowait()
                        except Empty:
                            pass
                        try:
                            self._tick_queue.put_nowait(data)
                        except Full:
                            logger.warning("Market dashboard queue still full after dropping its oldest update")
                        get_aqte_service().metrics.increment("dashboard_updates_coalesced")
                    
            except Exception as e:
                print(f"❌ Error processing tick: {e}")
                import traceback
                traceback.print_exc()
    
    async def _drain_tick_queue(self, max_ticks: int = 64, budget_ms: float = 8.0) -> int:
        """Publish a bounded burst of dashboard updates without a fixed tick-rate ceiling."""
        started = time_module.perf_counter()
        processed = 0
        while processed < max_ticks:
            if processed and (time_module.perf_counter() - started) * 1000 >= budget_ms:
                break
            try:
                data = self._tick_queue.get_nowait()
            except Empty:
                break
            try:
                await self._update_and_broadcast(data)
            except Exception:
                logger.exception("Market dashboard tick broadcast failed")
            processed += 1
            await asyncio.sleep(0)
        return processed

    async def _update_and_broadcast(self, data: Dict[str, Any]):
        """Update cache and broadcast to WebSocket clients.
        
        Split into fast path (broadcast immediately) and slow path (analysis in background)
        to prevent event loop starvation.
        """
        symbol = data["symbol"]
        
        # Recalculate market status fresh for every broadcast
        current_status = get_market_status()
        old_status = data.get("status", "UNKNOWN")
        data["status"] = current_status
        
        # 🔔 Alert on status change
        if old_status != current_status:
            print(f"\n{'='*80}")
            print(f"🔔 MARKET STATUS TRANSITION: {symbol}")
            print(f"   {old_status} → {current_status}")
            print(f"   Time: {datetime.now(IST).strftime('%H:%M:%S')}")
            print(f"{'='*80}\n")
        
        # ── FAST PATH: Use cached PCR and analysis, broadcast immediately ──
        
        # PCR: Use cached data only (no HTTP calls in fast path)
        try:
            from services.pcr_service import _PCR_CACHE
            pcr_data = _PCR_CACHE.get(symbol, {})
            data["pcr"] = pcr_data.get("pcr", 0.0)
            data["callOI"] = pcr_data.get("callOI", 0)
            data["putOI"] = pcr_data.get("putOI", 0)
            current_oi = pcr_data.get("oi", data.get("oi", 0))
            data["oi"] = current_oi
            
            # Calculate OI Change
            prev_oi = self.last_oi.get(symbol, current_oi)
            oi_change = current_oi - prev_oi
            oi_change_percent = (oi_change / prev_oi * 100) if prev_oi > 0 else 0
            data["oi_change"] = round(oi_change_percent, 2)
            self.last_oi[symbol] = current_oi
        except Exception:
            data["pcr"] = 0.0
            data["callOI"] = 0
            data["putOI"] = 0
            data["oi_change"] = 0.0
        
        # Multi-timeframe candle building (3m, 5m, 15m)
        try:
            from datetime import datetime as _dt
            _now_ist = _dt.now(IST)
            _sym = data["symbol"]
            _price = data["price"]
            _vol = int(data.get("volume") or 0)
            _oi = int(data.get("oi") or 0)
            await self._update_5min_candle(_sym, _price, _vol, _oi, _now_ist)
            await self._update_all_timeframe_candles(_sym, _price, _vol, _oi, _now_ist)
        except Exception:
            pass
        
        # Analysis: Use cached analysis (fast, no computation)
        try:
            cache_key = f"ws_analysis:{symbol}"
            cached_json = await self.cache.get(cache_key)
            if cached_json:
                import json
                data["analysis"] = json.loads(cached_json)
            else:
                data["analysis"] = None
        except Exception:
            data["analysis"] = None
        
        # Order flow: strip raw depth before broadcast
        raw_depth = data.pop("_raw_depth", {})
        data.pop("_raw_bid", None)
        
        # Order flow: process on EVERY tick (lightweight, no HTTP)
        try:
            from services.order_flow_analyzer import order_flow_analyzer
            buy_levels = raw_depth.get("buy", [])
            sell_levels = raw_depth.get("sell", [])
            synthetic_tick = {
                "instrument_token": 0,
                "last_price": data.get("price", 0),
                "volume_traded": data.get("volume", 0),
                "oi": data.get("oi", 0),
                "ohlc": {"open": data.get("open", 0), "high": data.get("high", 0),
                          "low": data.get("low", 0), "close": data.get("close", 0)},
                "depth": raw_depth,
                "bid": buy_levels[0].get("price", 0) if buy_levels else 0,
                "ask": sell_levels[0].get("price", 0) if sell_levels else 0,
            }
            await order_flow_analyzer.process_zerodha_tick(synthetic_tick, symbol)
            of_metrics = order_flow_analyzer.get_current_metrics(symbol)
            if of_metrics:
                data["orderFlow"] = of_metrics
        except Exception as e:
            import traceback
            print(f"⚠️ OrderFlow fast-path error for {symbol}: {e}")
            traceback.print_exc()

        # ── BROADCAST IMMEDIATELY (non-blocking) ──
        await self.cache.set_market_data(data["symbol"], data)
        await self.ws_manager.broadcast({
            "type": "tick",
            "data": data
        })
        
        # ── SLOW PATH: Run heavy analysis in background task ──
        asyncio.create_task(self._run_background_analysis(symbol, dict(data), raw_depth))
    
    async def _run_background_analysis(self, symbol: str, data: Dict[str, Any], raw_depth: Dict):
        """Run heavy analysis in background without blocking tick broadcasts."""
        # Per-symbol semaphore: each index analyses independently (no cross-symbol blocking)
        if symbol not in self._analysis_semaphores:
            self._analysis_semaphores[symbol] = asyncio.Semaphore(1)
        sem = self._analysis_semaphores[symbol]

        if sem.locked():
            return  # This symbol is already being analysed — skip duplicate

        async with sem:
            try:
                await asyncio.sleep(0)

                is_trading = data.get("status") == "LIVE"
                # TTL 2s during LIVE (was 5s) → analysis refreshes 2.5× faster during intraday reversals
                cache_ttl = 2 if is_trading else 60
                cache_key = f"ws_analysis:{symbol}"

                # Check if analysis cache is still valid
                if is_trading:
                    cached_json = await self.cache.get(cache_key)
                    if cached_json:
                        return
                
                # PCR fetch (HTTP) — stagger across symbols within a 15s window
                try:
                    pcr_service = get_pcr_service()
                    current_second = int(time_module.time()) % 15
                    stagger_map = {"NIFTY": 0, "BANKNIFTY": 5, "SENSEX": 10}
                    expected_second = stagger_map.get(symbol, 0)
                    if abs(current_second - expected_second) <= 3 or current_second < 3:
                        await pcr_service.get_pcr_data(symbol)
                except Exception:
                    pass
                
                await asyncio.sleep(0)
                
                # Heavy analysis — run CPU-bound parts with yields
                try:
                    from services.instant_analysis import InstantSignal, calculate_emas_from_cache, calculate_market_structure_from_cache
                    
                    data = await calculate_emas_from_cache(self.cache, data["symbol"], data)
                    await asyncio.sleep(0)
                    
                    market_structure = await calculate_market_structure_from_cache(self.cache, data["symbol"], data)
                    data.update(market_structure)
                    await asyncio.sleep(0)
                    
                    analysis_result = await InstantSignal.analyze_tick(data)
                    await asyncio.sleep(0)
                    
                    if analysis_result:
                        try:
                            import json
                            await self.cache.set(cache_key, json.dumps(analysis_result), expire=cache_ttl)
                        except Exception:
                            pass
                        
                        if int(time_module.time()) % 10 == 0:
                            print(f"✅ Analysis: {symbol} signal={analysis_result.get('signal')}")
                except Exception as e:
                    if int(time_module.time()) % 30 == 0:
                        print(f"❌ Analysis failed for {symbol}: {e}")
                
                await asyncio.sleep(0)
                
                # Order flow: now processed in fast path (every tick), removed from here
                    
            except Exception as e:
                print(f"❌ Background task error for {symbol}: {e}")
    
    async def _fetch_and_cache_last_data(self):
        """Fetch last traded data from Zerodha and cache it - works even when market is closed."""
        try:
            from kiteconnect import KiteConnect
            from kiteconnect.exceptions import TokenException
            print("📊 Fetching last traded data from Zerodha...")
            
            # 🔥 FIX: Use fresh settings to pick up token refreshed in .env
            from config import get_settings
            fresh = get_settings()
            
            kite = KiteConnect(api_key=fresh.zerodha_api_key)
            kite.set_access_token(fresh.zerodha_access_token)
            
            # 🔥 Fetch prev day OHLC if not already loaded (needed for CRT)
            if not PREV_DAY_OHLC:
                self._fetch_prev_day_ohlc(kite)
            
            # Index symbols for quote API (for price)
            index_symbols = {
                settings.nifty_token: "NSE:NIFTY 50",
                settings.banknifty_token: "NSE:NIFTY BANK",
                settings.sensex_token: "BSE:SENSEX",
                256170: "NSE:INDIA VIX",
            }
            
            # Futures instrument tokens for volume data (indices don't have volume, but futures do!)
            futures_tokens = {
                "NIFTY": settings.nifty_fut_token,
                "BANKNIFTY": settings.banknifty_fut_token,
                "SENSEX": settings.sensex_fut_token
            }
            
            # Fetch quotes for spot prices (works even when market is closed)
            quotes = kite.quote(list(index_symbols.values()))
            
            # 🔥 Fetch futures quotes for volume data
            # Need to get trading symbols from instruments first, then fetch quotes
            futures_quotes = {}
            try:
                # Fetch all NFO instruments to get trading symbols
                print("📥 Fetching instruments to find futures trading symbols...")
                from services.instrument_catalog import instrument_catalog
                nfo_instruments = instrument_catalog.get(kite, "NFO")
                bfo_instruments = instrument_catalog.get(kite, "BFO") if "SENSEX" in futures_tokens else []
                
                # Map tokens to trading symbols
                token_to_symbol = {}
                for inst in nfo_instruments + bfo_instruments:
                    token_to_symbol[inst['instrument_token']] = {
                        'tradingsymbol': inst['tradingsymbol'],
                        'exchange': inst['exchange']
                    }
                
                # Build quote keys using trading symbols
                quote_keys = []
                for symbol, token in futures_tokens.items():
                    if token and token in token_to_symbol:
                        inst = token_to_symbol[token]
                        quote_key = f"{inst['exchange']}:{inst['tradingsymbol']}"
                        quote_keys.append(quote_key)
                        print(f"🎯 {symbol} futures: {quote_key} (token={token})")
                
                # Fetch quotes
                if quote_keys:
                    futures_quotes = kite.quote(quote_keys)
                    print(f"📊 Fetched futures quotes: {list(futures_quotes.keys())}")
                else:
                    print("⚠️ No valid futures trading symbols found")
                    
            except Exception as e:
                print(f"❌ Error fetching futures quotes: {e}")
                futures_quotes = {}
            
            
            # Process and cache each symbol's data
            for token, symbol_name in TOKEN_SYMBOL_MAP.items():
                idx_symbol = index_symbols.get(token)
                if idx_symbol and idx_symbol in quotes:
                    quote = quotes[idx_symbol]
                    ohlc = quote['ohlc']
                    ltp = quote['last_price']
                    prev_close = ohlc['close']
                    
                    # Calculate change
                    change = ltp - prev_close
                    change_percent = (change / prev_close * 100) if prev_close else 0
                    
                    # Determine trend
                    if change > 0:
                        trend = "bullish"
                    elif change < 0:
                        trend = "bearish"
                    else:
                        trend = "neutral"
                    
                    # 🔥 FIX: Get volume from futures (indices don't have spot volume)
                    volume = 0
                    matched_key = None
                    
                    # CRITICAL: Use exact symbol matching with word boundaries
                    # "NIFTY" should NOT match "BANKNIFTY", "FINNIFTY", etc.
                    # Look for "NFO:NIFTY25" or "BFO:SENSEX26" at the START after exchange prefix
                    for fut_key, fut_quote in futures_quotes.items():
                        # Extract symbol after exchange (NFO: or BFO:)
                        if ':' in fut_key:
                            exchange_symbol = fut_key.split(':', 1)[1]  # e.g., "NIFTY25DECFUT" or "SENSEX26JANFUT"
                            
                            # Exact match: symbol must be at START of trading symbol
                            # Check for both 25 (Dec 2025) and 26 (Jan 2026+) contracts
                            # NIFTY25 matches "NIFTY25DECFUT" but NOT "BANKNIFTY25DECFUT"
                            # SENSEX26 matches "SENSEX26JANFUT"
                            if (exchange_symbol.startswith(f"{symbol_name}25") or 
                                exchange_symbol.startswith(f"{symbol_name}26")) and 'FUT' in exchange_symbol:
                                volume = fut_quote.get('volume', 0)
                                matched_key = fut_key
                                print(f"💹 {symbol_name} futures volume from {fut_key}: {volume:,}")
                                break
                    
                    # Log if no futures contract matched
                    if volume == 0 and symbol_name == "SENSEX":
                        print("⚠️ SENSEX futures volume not found - check if BFO:SENSEX26JANFUT is in quotes")
                        print(f"   Configured token: {futures_tokens.get('sensex_fut_token', 'NOT SET')}")
                    
                    if volume == 0 and not matched_key and symbol_name != "SENSEX":
                        print(f"⚠️ No futures contract found for {symbol_name}")
                        print(f"   Expected: {symbol_name}25DECFUT or {symbol_name}26JANFUT")
                    
                    # Store volume in QUOTE_VOLUMES cache for later use
                    QUOTE_VOLUMES[symbol_name] = volume
                    print(f"💾 Stored futures volume for {symbol_name}: {volume:,}")
                    
                    # Get previous day OHLC for CRT analysis
                    pd_ohlc = PREV_DAY_OHLC.get(symbol_name, {})
                    
                    # Create normalized data
                    data = {
                        "symbol": symbol_name,
                        "price": round(ltp, 2),
                        "change": round(change, 2),
                        "changePercent": round(change_percent, 2),
                        "high": round(ohlc['high'], 2),
                        "low": round(ohlc['low'], 2),
                        "open": round(ohlc['open'], 2),
                        "close": round(prev_close, 2),
                        "volume": volume,  # ✅ From futures, not spot!
                        "oi": quote.get('oi', 0),
                        "pcr": 0.0,  # Will be updated by PCR service
                        "callOI": 0,
                        "putOI": 0,
                        "trend": trend,
                        "timestamp": datetime.now(IST).isoformat(),
                        "status": get_market_status(),
                        # 🔥 Previous day data for CRT/pivot calculations
                        "prev_day_high": round(pd_ohlc["high"], 2) if pd_ohlc.get("high") else None,
                        "prev_day_low": round(pd_ohlc["low"], 2) if pd_ohlc.get("low") else None,
                        "prev_day_close": round(prev_close, 2),
                    }
                    
                    # Update PREV_CLOSE
                    PREV_CLOSE[symbol_name] = prev_close
                    
                    # Cache the data
                    await self.cache.set_market_data(symbol_name, data)

                    # 🕯️ Build multi-timeframe OHLCV candles even in REST fallback mode
                    # Without this, analysis_candles:{symbol} stays empty and OI Momentum
                    # always returns NO_SIGNAL while the WebSocket is down.
                    try:
                        from datetime import datetime as _dt_rest
                        _tf_ts = _dt_rest.now(IST)
                        _tf_price = data["price"]
                        _tf_vol = int(data.get("volume") or 0)
                        _tf_oi = int(data.get("oi") or 0)
                        await self._update_5min_candle(symbol_name, _tf_price, _tf_vol, _tf_oi, _tf_ts)
                        await self._update_all_timeframe_candles(symbol_name, _tf_price, _tf_vol, _tf_oi, _tf_ts)
                    except Exception:
                        pass  # candle errors must never interrupt the REST polling loop
                    
                    # 📡 BROADCAST when in REST fallback mode
                    if self._using_rest_fallback:
                        await self.ws_manager.broadcast({
                            "type": "tick",
                            "data": data
                        })
                    
                    print(f"✅ {symbol_name}: ₹{ltp:,.2f} ({change_percent:+.2f}%) - Last traded data cached")
            
            print("✅ All last traded data cached and ready for display")
            return True
            
        except TokenException as e:
            print("\n" + "="*80)
            print("🔴 ZERODHA TOKEN ERROR - ACCESS TOKEN HAS EXPIRED!")
            print("="*80)
            print(f"Error: {e}")
            print("\n💡 SOLUTION:")
            print("   1. Zerodha access tokens expire DAILY (every 24 hours)")
            print("   2. Generate a new token using one of these methods:\n")
            print("   METHOD A - Quick Token Fix Script:")
            print("      python quick_token_fix.py")
            print("\n   METHOD B - Manual Token Generation:")
            print("      Step 1: Open in browser:")
            print(f"              https://kite.zerodha.com/connect/login?api_key={settings.zerodha_api_key}")
            print("      Step 2: Login with your Zerodha credentials")
            print("      Step 3: Copy request_token from redirect URL")
            print("      Step 4: Run: python backend/get_token.py")
            print("      Step 5: Paste request_token and press Enter")
            print("\n   3. Token will be auto-saved to backend/.env")
            print("   4. Backend will auto-reconnect when token file changes")
            print("\n🔄 Waiting for new token... (watching .env file)")
            print("="*80 + "\n")
            return False
            
        except Exception as e:
            error_msg = str(e)
            print(f"❌ Failed to fetch last traded data: {error_msg}")
            
            # Provide context-specific error messages
            if "403" in error_msg or "Forbidden" in error_msg:
                print("⚠️  ACCESS DENIED - Likely token expiration issue")
            elif "connection" in error_msg.lower():
                print("⚠️  CONNECTION ERROR - Check internet connection")
            elif "timeout" in error_msg.lower():
                print("⚠️  TIMEOUT - Zerodha API may be slow or unavailable")
            
            import traceback
            traceback.print_exc()
            return False
    
    def _on_connect(self, ws, response):
        """Callback when connected to Zerodha."""
        print("✅ Connected to Zerodha KiteTicker")
        print(f"📊 Connection response: {response}")
        
        # 🔥 Set connection flag
        self._is_connected = True
        self._using_rest_fallback = False
        self._consecutive_403_errors = 0
        self._ws_recovery_after = None
        
        # 🔥 Notify watchdog of connection
        feed_watchdog.on_connect()
        
        # 🟢 Mark auth as successful
        auth_state_manager.mark_api_success()

        self._connection_generation += 1
        with self._tick_lock:
            self._event_live_symbols = set()
        from services.engine_events import get_engine_event_service
        get_engine_event_service().publish_threadsafe(
            "MARKET_DATA_CONNECTED", "Zerodha market-data WebSocket connected",
            severity="success", source="market_feed",
            idempotency_key=f"feed-connected:{self._connection_generation}",
        )
        tokens = list(TOKEN_SYMBOL_MAP) + list(FUT_TOKEN_MAP)
        ws.subscribe(tokens)
        ws.set_mode(ws.MODE_FULL, tokens)
        self._prepare_request = (ws, self._connection_generation)
        if self._loop is None or self._loop.is_closed():
            logger.error("Market connection preparation unavailable: application event loop is not running")
            return
        self._loop.call_soon_threadsafe(self._schedule_connection_preparation)

    def _schedule_connection_preparation(self):
        if self._prepare_task is None or self._prepare_task.done():
            self._prepare_task = asyncio.create_task(self._prepare_connection(), name="kite-market-preparation")

    async def _prepare_connection(self):
        while self._prepare_request is not None:
            ws, generation = self._prepare_request
            self._prepare_request = None
            ready = False
            try:
                from services.aqte_service import get_aqte_service
                with get_aqte_service().metrics.measure("preparation.connection_context"):
                    ready = await asyncio.to_thread(self._load_connection_context, ws, generation)
            except Exception:
                logger.exception("Shared Kite connection preparation failed; readiness remains incomplete")
            if not ready and generation == self._connection_generation and self._is_connected:
                await asyncio.sleep(60)
                if generation == self._connection_generation and self._is_connected and self._prepare_request is None:
                    self._prepare_request = (ws, generation)

    def _load_connection_context(self, ws, generation):
        # Fetch real previous close prices using KiteConnect
        kite = None
        try:
            from kiteconnect import KiteConnect
            # 🔥 FIX: Use fresh settings to pick up token refreshed in .env
            from config import get_settings
            fresh = get_settings()
            kite = KiteConnect(api_key=fresh.zerodha_api_key)
            kite.set_access_token(fresh.zerodha_access_token)
            tokens = list(TOKEN_SYMBOL_MAP.keys())
            # Map tokens to tradingsymbols for quote API
            token_to_symbol = TOKEN_SYMBOL_MAP
            # Zerodha quote API expects tradingsymbols with exchange, but for indices, use index names
            index_symbols = {
                settings.nifty_token: "NSE:NIFTY 50",
                settings.banknifty_token: "NSE:NIFTY BANK",
                settings.sensex_token: "BSE:SENSEX"
            }
            print(f"📊 Fetching quotes for: {list(index_symbols.values())}")
            quotes = kite.quote(list(index_symbols.values()))
            # Update PREV_CLOSE with real values
            for token, symbol in token_to_symbol.items():
                idx_symbol = index_symbols.get(token)
                if idx_symbol and idx_symbol in quotes:
                    close_val = quotes[idx_symbol]['ohlc']['close']
                    PREV_CLOSE[symbol] = close_val
                    print(f"💹 {symbol} previous close: {close_val}")
            print(f"🔄 Updated PREV_CLOSE: {PREV_CLOSE}")
        except Exception as e:
            print(f"⚠️ Failed to fetch real previous close: {e}")
        
        # 🔥 Fetch previous day OHLC for CRT (Candle Range Theory) analysis
        try:
            self._fetch_prev_day_ohlc(kite)
        except Exception as e:
            print(f"⚠️ Failed to fetch prev day OHLC: {e}")

        # 🐘 Resolve current-month futures tokens (live volume + Big Player Radar)
        try:
            self._resolve_futures_tokens(kite)
        except Exception as e:
            print(f"⚠️ Futures token resolution error: {e}")

        # Subscribe to instrument tokens (indices + current-month futures)
        if generation != self._connection_generation or not self._is_connected:
            return
        tokens = list(TOKEN_SYMBOL_MAP.keys()) + list(FUT_TOKEN_MAP.keys())
        print(f"📊 Subscribing to tokens: {tokens}")
        ws.subscribe(tokens)
        ws.set_mode(ws.MODE_FULL, tokens)
        from services.aqte_service import get_aqte_service
        get_aqte_service().attach(kite, ws, PREV_CLOSE, PREV_DAY_OHLC)
        print(f"📊 Subscribed to: {list(TOKEN_SYMBOL_MAP.values()) + [f'{s} FUT' for s in FUT_TOKEN_MAP.values()]}")
        print("✅ Market feed is now LIVE - Waiting for ticks...")
        return all(PREV_DAY_OHLC.get(symbol, {}).get("prepared_for") == datetime.now(IST).date().isoformat()
                   and symbol in FUT_TOKEN_MAP.values() for symbol in ("NIFTY", "BANKNIFTY", "SENSEX"))
    
    def _fetch_prev_day_ohlc(self, kite=None):
        """Fetch previous trading day OHLC via historical_data API for CRT analysis."""
        global PREV_DAY_OHLC
        try:
            if not kite:
                from kiteconnect import KiteConnect
                # 🔥 FIX: Use fresh settings to pick up token refreshed in .env
                from config import get_settings
                fresh = get_settings()
                kite = KiteConnect(api_key=fresh.zerodha_api_key)
                kite.set_access_token(fresh.zerodha_access_token)

            from datetime import timedelta
            today = datetime.now(IST).date()
            # Go back up to 7 days to find previous trading day (skip weekends/holidays)
            from_date = today - timedelta(days=7)
            to_date = today - timedelta(days=1)

            index_tokens = {
                settings.nifty_token: "NIFTY",
                settings.banknifty_token: "BANKNIFTY",
                settings.sensex_token: "SENSEX",
            }

            print(f"📅 Fetching previous day OHLC (from {from_date} to {to_date})...")
            for token, symbol in index_tokens.items():
                if PREV_DAY_OHLC.get(symbol, {}).get("prepared_for") != today.isoformat():
                    PREV_DAY_OHLC.pop(symbol, None)
                try:
                    data = kite.historical_data(
                        instrument_token=token,
                        from_date=from_date,
                        to_date=to_date,
                        interval="day",
                    )
                    if data and len(data) > 0:
                        # Last entry is the most recent previous trading day
                        prev = data[-1]
                        PREV_DAY_OHLC[symbol] = {
                            "open": prev["open"],
                            "high": prev["high"],
                            "low": prev["low"],
                            "close": prev["close"],
                            "session_day": str(prev["date"])[:10],
                            "prepared_for": today.isoformat(),
                        }
                        print(f"  📊 {symbol} prev day: H={prev['high']}, L={prev['low']}, C={prev['close']}")
                    else:
                        print(f"  ⚠️ {symbol}: No historical data found")
                except Exception as e:
                    print(f"  ❌ {symbol} historical fetch failed: {e}")

            print(f"✅ PREV_DAY_OHLC loaded for {list(PREV_DAY_OHLC.keys())}")
        except Exception as e:
            print(f"❌ Failed to fetch prev day OHLC: {e}")
            import traceback
            traceback.print_exc()

    def _on_close(self, ws, code, reason):
        """Callback when connection is closed."""
        if self.kws is not None and ws is not self.kws:
            # A replaced ticker closing late must not mark the new, healthy connection as down.
            print(f"ℹ️ Ignoring close of a replaced Zerodha connection: {code} - {reason}")
            return
        print(f"🔌 Zerodha connection closed: {code} - {reason}")
        
        # 🔥 Clear connection flag
        self._is_connected = False
        self._connection_generation += 1
        self._prepare_request = None
        from services.aqte_service import get_aqte_service
        get_aqte_service().set_feed_connection(False)
        from services.engine_events import get_engine_event_service
        get_engine_event_service().publish_threadsafe(
            "MARKET_DATA_DISCONNECTED", f"Market-data WebSocket disconnected (code {code})",
            severity="warning", source="market_feed",
            idempotency_key=f"feed-disconnected:{self._connection_generation}:{code}",
        )
        
        # 🔥 Notify watchdog of disconnection
        feed_watchdog.on_disconnect()
    
    def _on_error(self, ws, code, reason):
        """Callback on error."""
        error_msg = f"{code} - {reason}"
        
        # KiteTicker reports every unclean close as 1006; only a rejected handshake is an auth failure.
        reason_text = str(reason)
        is_403_error = "403" in reason_text or "forbidden" in reason_text.lower()
        
        if is_403_error:
            self._consecutive_403_errors += 1
            
            # Only print detailed error on FIRST occurrence
            if self._consecutive_403_errors == 1:
                print(f"\n❌ Zerodha WebSocket error: {error_msg}")
                print("\n" + "="*80)
                print("🔴 ZERODHA ACCESS TOKEN ERROR (403 Forbidden)")
                print("="*80)
                print("❌ Token has expired or is invalid")
                print("\n💡 QUICK FIX:")
                print("   1. Click LOGIN button in the UI")
                print("   2. Or run: python quick_token_fix.py")
                print("\n🔄 Switching to REST API fallback mode...")
                print(f"   (WebSocket recovery retried every {REST_WS_RECOVERY_SECONDS}s+ during market hours)")
                print("="*80 + "\n")
                
                # Notify watchdog and auth manager
                feed_watchdog.on_error(Exception(error_msg))
                auth_state_manager.mark_api_failure(Exception(error_msg))
            
            # After 3 failures, stop the websocket and enable REST fallback
            if self._consecutive_403_errors >= 3:
                print("🛑 Stopping WebSocket retries (3 consecutive 403 errors)")
                print("📡 Using REST API polling for market data until token refresh")
                self._using_rest_fallback = True
                
                # Disconnect WebSocket to stop error spam
                if self.kws:
                    try:
                        self.kws.close()
                    except Exception:
                        pass
        else:
            # Non-403 errors - log normally
            print(f"⚠️  Zerodha error (code {code}): {reason}")
            print("   → Will attempt reconnection...")
            feed_watchdog.on_error(Exception(error_msg))
            
            # Reset 403 counter if we get different error
            self._consecutive_403_errors = 0
    
    def _on_reconnect(self, ws, attempts_count):
        """Callback on reconnect attempt.
        
        🔥 CRITICAL FIX: Re-subscribe to instruments after reconnect
        This prevents the "reconnecting forever" issue where WebSocket 
        reconnects but never receives ticks.
        """
        print(f"🔄 Reconnecting... Attempt {attempts_count}")
        from services.engine_events import get_engine_event_service
        get_engine_event_service().publish_threadsafe(
            "MARKET_DATA_RECONNECTING", f"Market-data reconnect attempt {attempts_count}",
            severity="warning", source="market_feed",
            idempotency_key=f"feed-reconnect:{self._connection_generation}:{attempts_count}",
        )
        
        # 🔥 CRITICAL: Re-subscribe to all instruments after reconnect
        # The KiteTicker library handles the TCP reconnection automatically,
        # but we must re-subscribe to get ticks again
        try:
            if ws and hasattr(ws, 'subscribe'):
                tokens = list(TOKEN_SYMBOL_MAP.keys()) + list(FUT_TOKEN_MAP.keys())
                print(f"   📡 Re-subscribing to {len(tokens)} tokens: {list(TOKEN_SYMBOL_MAP.values()) + [f'{s} FUT' for s in FUT_TOKEN_MAP.values()]}")
                ws.subscribe(tokens)
                ws.set_mode(ws.MODE_FULL, tokens)
                print("   ✅ Re-subscription sent")
            else:
                print("   ⚠️  WebSocket object not ready for re-subscription")
        except Exception as e:
            print(f"   ❌ Re-subscription failed: {e}")
            import traceback
            traceback.print_exc()
    
    def _on_noreconnect(self, ws):
        """Callback when reconnect fails.
        
        🔥 CRITICAL: This means KiteTicker has given up on automatic reconnection.
        We need to trigger our own reconnection logic.
        """
        print("❌ KiteTicker reconnect failed - automatic retries exhausted")
        
        # Set connection flag to False so scheduler can detect and fix
        self._is_connected = False
        
        # 🔥 FIX: Activate REST API fallback when WebSocket reconnection fails,
        # not just on 403 errors. This ensures data keeps flowing to the UI
        # while the scheduler attempts to re-establish the WebSocket.
        if not self._using_rest_fallback:
            print("📡 Activating REST API fallback mode (WebSocket reconnect exhausted)")
            self._using_rest_fallback = True
        
        # Notify watchdog
        feed_watchdog.on_disconnect()
        
        # Schedule a reconnect attempt in the main loop
        print("   ⏳ Reconnection will be attempted by the scheduler in the next check")
    
    async def _validate_token_before_connect(self) -> bool:
        """Pre-flight check: Validate token using REST API before attempting WebSocket.
        
        This prevents 403 errors from reaching KiteTicker by testing the token first.
        Returns True if token is valid, False otherwise.
        """
        try:
            from kiteconnect import KiteConnect
            from kiteconnect.exceptions import TokenException
            
            # 🔥 FIX: Use fresh settings to pick up token refreshed in .env
            from config import get_settings
            fresh = get_settings()
            
            print("🔍 Pre-flight token validation...")
            kite = KiteConnect(api_key=fresh.zerodha_api_key)
            kite.set_access_token(fresh.zerodha_access_token)
            
            # Simple profile check - if this works, token is valid
            profile = await asyncio.to_thread(kite.profile)
            print(f"✅ Token validated - User: {profile.get('user_name', 'Unknown')}")
            print(f"   Email: {profile.get('email', 'Unknown')}")
            
            # Keep REST fallback until KiteTicker actually connects.
            self._consecutive_403_errors = 0
            self._retry_delay = 5
            
            return True
            
        except TokenException as e:
            print(f"❌ Token validation FAILED: {e}")
            print("🔴 Token is expired or invalid - skipping WebSocket connection")
            auth_state_manager.mark_api_failure(e)
            return False
        except Exception as e:
            print(f"⚠️ Token validation error: {e}")
            return False
    
    async def _fetch_and_cache_last_data_safe(self):
        """Safely fetch data in background without blocking startup."""
        try:
            print("🔄 Fetching last available market data in background...")
            data_cached = await self._fetch_and_cache_last_data()
            
            if data_cached:
                print("✅ Last market data cached successfully")
                print("   → UI will show last traded prices even when market is closed")
            else:
                print("⚠️ Could not fetch last market data")
        except Exception as e:
            print(f"⚠️ Background data fetch failed: {e}")
            print("   → Will continue with live WebSocket data")
    
    def _rest_ws_recovery_due(self) -> bool:
        """REST quotes keep the dashboard alive, but AQTE needs KiteTicker ticks."""
        if not (self.running and self._using_rest_fallback and is_market_open()):
            self._ws_recovery_after = None
            return False
        now = time_module.monotonic()
        if self._ws_recovery_after is None:
            self._ws_recovery_after = now + REST_WS_RECOVERY_SECONDS
            return False
        return now >= self._ws_recovery_after

    async def _attempt_reconnect(self):
        """Attempt to reconnect with exponential backoff and token validation."""
        try:
            # Check if we should wait before retrying (exponential backoff)
            if self._last_connection_attempt:
                time_since_last = (datetime.now(IST) - self._last_connection_attempt).total_seconds()
                if time_since_last < self._retry_delay:
                    print(f"⏳ Waiting {self._retry_delay - int(time_since_last)}s before next retry...")
                    return
            
            self._last_connection_attempt = datetime.now(IST)
            
            print("\n" + "="*80)
            print("🔄 AUTO-RECONNECTING TO ZERODHA")
            print("="*80)
            
            # Stop current connection
            if self.kws:
                print("🛑 Closing old connection...")
                try:
                    self.kws.close()
                except Exception as e:
                    print(f"⚠️ Error closing websocket: {e}")
                
                await asyncio.sleep(2)
            
            # Reload settings (in case token was updated)
            from config import get_settings
            get_settings.cache_clear()
            fresh_settings = get_settings()
            
            # 🔥 Validate token BEFORE attempting WebSocket connection
            token_valid = await self._validate_token_before_connect()
            
            if not token_valid:
                print("🔴 Token validation failed - cannot reconnect")
                print("📡 Continuing with REST API fallback mode")
                self._using_rest_fallback = True
                
                # Increase retry delay exponentially: 5s → 15s → 30s → 60s (max)
                self._retry_delay = min(self._retry_delay * 2, 60)
                print(f"⏳ Next retry in {self._retry_delay} seconds")
                print("="*80 + "\n")
                return
            
            # Re-initialize KiteTicker with validated token
            print("🔧 Re-initializing KiteTicker with fresh token...")
            from kiteconnect import KiteTicker
            self.kws = KiteTicker(
                fresh_settings.zerodha_api_key,
                fresh_settings.zerodha_access_token
            )
            
            # Assign callbacks
            self.kws.on_ticks = self._on_ticks
            self.kws.on_order_update = self._on_order_update
            self.kws.on_connect = self._on_connect
            self.kws.on_close = self._on_close
            self.kws.on_error = self._on_error
            self.kws.on_reconnect = self._on_reconnect
            self.kws.on_noreconnect = self._on_noreconnect
            
            # Connect
            print("🔗 Reconnecting to Zerodha KiteTicker...")
            self.kws.connect(threaded=True)
            print("✅ AUTO-RECONNECT COMPLETE")
            print("="*80 + "\n")
            
            # Reset retry delay on successful connection attempt
            self._retry_delay = 5
            
        except Exception as e:
            print(f"❌ Auto-reconnect failed: {e}")
            auth_state_manager.mark_api_failure(e)
            self._using_rest_fallback = True
            
            # Increase retry delay
            self._retry_delay = min(self._retry_delay * 2, 60)
            print(f"⏳ Next retry in {self._retry_delay} seconds")
            print("="*80 + "\n")
    
    async def start(self):
        """Start the market feed service."""
        from kiteconnect.exceptions import TokenException

        # The scheduler retries every 10s while disconnected; without this guard
        # each retry spawns another feed loop and another KiteTicker.
        if self._feed_loop_active:
            print("ℹ️ Market feed loop already active — skipping duplicate start")
            return
        self._feed_loop_active = True

        self.running = True
        self._loop = asyncio.get_event_loop()
        
        # Check if we have valid credentials (re-read .env: the token is
        # written after login, long after this module was imported)
        fresh = reload_settings()
        if not fresh.zerodha_api_key or not fresh.zerodha_access_token:
            print("❌ Zerodha credentials not configured")
            print("⚠️ Set ZERODHA_API_KEY and ZERODHA_ACCESS_TOKEN in .env file")
            auth_state_manager.force_reauth()
            self._feed_loop_active = False
            return
        
        # 🔥 Start feed watchdog with auto-reconnect
        async def handle_reconnect():
            """Watchdog callback for auto-reconnect"""
            print("🐕 Watchdog triggered reconnection")
            
            # Check auth state first
            if auth_state_manager.requires_login:
                print("🔴 Cannot reconnect - Login required")
                return
            
            # Attempt reconnect
            await self._attempt_reconnect()
        
        await feed_watchdog.start(on_reconnect=handle_reconnect)
        
        # 🔥 Monitor auth state changes - auto-reconnect when user logs in
        last_auth_state = auth_state_manager.requires_login
        last_token_check_time = datetime.now(IST)
        
        # ASYNC: Fetch last traded data in background (don't block startup)
        print("🔄 Starting background data fetch (non-blocking)...")
        asyncio.create_task(self._fetch_and_cache_last_data_safe())
        
        try:
            # � FIX: Skip expensive REST API validation at startup (causes 9 AM connection delay)
            # Instead, trust token file age heuristic from auth_state_manager
            # REST fallback will activate ONLY if actual WebSocket connection fails with 403
            print("⚡ Skipping pre-flight token validation (trusting auth state manager)")
            print("   → Will auto-fallback to REST API ONLY if WebSocket fails with 403")
            
            # Proceed directly to WebSocket connection attempt
            # Initialize KiteTicker
            print("🔧 Initializing KiteTicker...")
            
            from kiteconnect import KiteTicker
            # 🔥 FIX: Use fresh settings to pick up token refreshed in .env
            fresh = reload_settings()
            print(f"🔑 Using access token …{(fresh.zerodha_access_token or '')[-6:]}")
            self.kws = KiteTicker(
                fresh.zerodha_api_key,
                fresh.zerodha_access_token
            )
            
            # Assign callbacks
            self.kws.on_ticks = self._on_ticks
            self.kws.on_order_update = self._on_order_update
            self.kws.on_connect = self._on_connect
            self.kws.on_close = self._on_close
            self.kws.on_error = self._on_error
            self.kws.on_reconnect = self._on_reconnect
            self.kws.on_noreconnect = self._on_noreconnect
            
            # Connect (non-blocking in thread)
            print("🔗 Connecting to Zerodha KiteTicker...")
            self.kws.connect(threaded=True)
            print("✅ Connection initiated (running in background)")
            last_access_token = fresh.zerodha_access_token
            
            # Process tick queue in async loop
            last_refresh_time = datetime.now(IST)
            last_rest_poll_time = datetime.now(IST)
            
            while self.running:
                current_time = datetime.now(IST)
                
                current_auth_state = auth_state_manager.requires_login
                token_changed = False
                if (current_time - last_token_check_time).total_seconds() >= 1:
                    current_token = get_settings().zerodha_access_token
                    token_changed = bool(current_token and current_token != last_access_token)
                    if token_changed:
                        last_access_token = current_token
                        self._last_connection_attempt = None
                        self._retry_delay = 5
                    last_token_check_time = current_time
                if token_changed or (last_auth_state and not current_auth_state):
                    print("\n" + "="*80)
                    print("🔐 AUTH STATE CHANGE DETECTED: User logged in!")
                    print("="*80)
                    print("🔄 Token has been refreshed - attempting WebSocket reconnection...")
                    
                    # Attempt to reconnect with new token
                    await self._attempt_reconnect()
                
                last_auth_state = current_auth_state
                
                # 📡 REST API FALLBACK: If WebSocket is down, poll REST API every 2 seconds
                # This keeps UI updated smoothly during connection issues
                if self._using_rest_fallback and is_market_open():
                    if (current_time - last_rest_poll_time).total_seconds() >= 2:
                        # Fetch market data via REST API
                        success = await self._fetch_and_cache_last_data()
                        
                        if success:
                            # 🔥 FIX: Notify watchdog that data is flowing via REST
                            # This prevents a false "FEED_DISCONNECTED" banner in the UI
                            feed_watchdog.on_tick()
                            
                            # Send WebSocket status message to frontend
                            # This tells frontend we're in REST mode but still getting data
                            await self.ws_manager.broadcast({
                                "type": "status",
                                "status": "LIVE",
                                "message": "📡 Using REST API (WebSocket temporarily unavailable)"
                            })
                            
                            # Only print every 10th fetch to reduce log spam
                            if int((current_time - last_rest_poll_time).total_seconds()) % 20 == 0:
                                print("📡 REST API fallback: Market data fetched and broadcast")
                        
                        last_rest_poll_time = current_time

                if self._rest_ws_recovery_due():
                    print("📡 REST fallback cannot feed AQTE live ticks - retrying Zerodha WebSocket")
                    await self._attempt_reconnect()
                    self._ws_recovery_after = time_module.monotonic() + max(
                        REST_WS_RECOVERY_SECONDS, self._retry_delay
                    )
                
                # Refresh last traded data every 5 minutes (keeps data fresh even after market)
                if (current_time - last_refresh_time).total_seconds() > 300:  # 5 minutes
                    if not self._using_rest_fallback:  # Skip if already polling with REST
                        print("🔄 Refreshing last market data...")
                        await self._fetch_and_cache_last_data()
                    last_refresh_time = current_time
                
                # Drain a short bounded burst; the former three-tick cap throttled
                # the feed to 30 updates/sec while the loop slept for 100 ms.
                ticks_processed = await self._drain_tick_queue()
                
                # 🔥 HEARTBEAT CHECK: Detect stale connections (no ticks for 30+ seconds during market hours)
                market_status = get_market_status()
                if market_status in ("PRE_OPEN", "FREEZE", "LIVE"):
                    current_time = time_module.time()
                    if self.last_update_time:
                        most_recent = max(self.last_update_time.values())
                        time_since_tick = current_time - most_recent
                        
                        # If no ticks in last 30 seconds during market hours, it's stale
                        if time_since_tick > 30 and not self._using_rest_fallback:
                            # 🔥 STALE FEED DETECTED
                            print(f"\n⚠️  STALE FEED DETECTED - No ticks for {time_since_tick:.0f} seconds")
                            print("   Attempting to restart WebSocket connection...")
                            
                            # Trigger reconnect via watchdog
                            await feed_watchdog.trigger_reconnect()
                
                if not ticks_processed:
                    await asyncio.sleep(0.01)
                
        except TokenException as e:
            print("\n" + "="*80)
            print("🔴 ZERODHA TOKEN EXCEPTION")
            print("="*80)
            print(f"Error: {e}")
            print("\n💡 Your Zerodha access token has EXPIRED or is INVALID")
            print("   Tokens expire daily and must be regenerated.\n")
            print("🔧 QUICK FIX:")
            print("   1. Run: python quick_token_fix.py")
            print("   2. OR open: https://kite.zerodha.com/connect/login?api_key=" + settings.zerodha_api_key)
            print("   3. Login and copy request_token")
            print("   4. Run: python backend/get_token.py")
            print("\n🔄 Backend will automatically reconnect when token is updated")
            print("="*80 + "\n")
            
            # Don't retry immediately for token errors - wait for manual fix
            await asyncio.sleep(60)  # Wait 1 minute before checking again
            
        except Exception as e:
            from kiteconnect.exceptions import TokenException
            error_msg = str(e)
            error_msg = str(e)
            print(f"❌ Market feed error: {error_msg}")
            
            # Provide helpful error messages
            if "TokenError" in error_msg or "token" in error_msg.lower():
                print("⚠️ ACCESS TOKEN ERROR - Token may be expired or invalid")
                print("💡 Generate new token: https://kite.trade/connect/login?api_key=YOUR_API_KEY")
            elif "connection" in error_msg.lower():
                print("⚠️ CONNECTION ERROR - Check internet connection")
            elif "market" in error_msg.lower():
                print("⚠️ Market may be closed (9:15 AM - 3:30 PM IST)")
            
            await self._wait_and_retry()
        finally:
            self._feed_loop_active = False
    
    async def _wait_and_retry(self):
        """Wait and retry connection."""
        settings = reload_settings()
        retry_interval = settings.market_feed_retry_interval
        print(f"⏰ Will retry connection in {retry_interval} seconds...")
        print("💡 TIP: Make sure market is open (9:15 AM - 3:30 PM IST on trading days)")
        print("💡 TIP: Check your access token is valid (expires daily)")
        await asyncio.sleep(retry_interval)
        
        if self.running:
            print("🔄 Retrying Zerodha connection now...")
            # Restart the connection attempt
            try:
                if self.kws:
                    self.kws.close()
                    self.kws = None
                    await asyncio.sleep(2)
                
                # Re-initialize connection
                from kiteconnect import KiteTicker
                fresh = reload_settings()
                self.kws = KiteTicker(
                    fresh.zerodha_api_key,
                    fresh.zerodha_access_token
                )
                
                # Assign callbacks
                self.kws.on_ticks = self._on_ticks
                self.kws.on_order_update = self._on_order_update
                self.kws.on_connect = self._on_connect
                self.kws.on_close = self._on_close
                self.kws.on_error = self._on_error
                self.kws.on_reconnect = self._on_reconnect
                self.kws.on_noreconnect = self._on_noreconnect
                
                # Connect
                print("🔗 Attempting reconnection to Zerodha KiteTicker...")
                self.kws.connect(threaded=True)
                
                # Process tick queue using the same bounded fast path as normal operation.
                while self.running:
                    ticks_processed = await self._drain_tick_queue()
                    if not ticks_processed:
                        await asyncio.sleep(0.01)
                    
            except Exception as e:
                print(f"❌ Reconnection failed: {e}")
                # Try again
                await self._wait_and_retry()
    
    async def stop(self):
        """Stop the market feed service."""
        self.running = False
        self._feed_loop_active = False
        if self.kws:
            self.kws.close()
        self._is_connected = False
        self._connection_generation += 1
        self._prepare_request = None
        if self._prepare_task:
            self._prepare_task.cancel()
            try:
                await self._prepare_task
            except asyncio.CancelledError:
                pass
        print("🛑 Market feed stopped")
    
    async def reconnect_with_new_token(self, new_access_token: str):
        """Reconnect to Zerodha with new access token."""
        print("\n" + "="*80)
        print("🔄 NEW TOKEN DETECTED - AUTO RECONNECTION STARTING")
        print("="*80)
        print(f"📝 New Token: {new_access_token[:20]}...")
        
        # Stop current connection gracefully
        print("🛑 Stopping current connection...")
        if self.kws:
            try:
                self.kws.close()
            except Exception as e:
                print(f"⚠️ Error closing old connection: {e}")
        
        self.running = False
        await asyncio.sleep(1)  # Quick cleanup (reduced from 3s)
        
        # Reload settings from .env file (clear cache)
        print("📂 Reloading settings from .env file...")
        from config import get_settings
        
        # Clear the cache to force reload
        get_settings.cache_clear()
        
        # Get fresh settings
        fresh_settings = get_settings()
        print(f"✅ Settings reloaded. New token: {fresh_settings.zerodha_access_token[:20]}...")
        
        # Update module-level settings
        global settings
        settings = fresh_settings
        
        # Start new connection
        print("🚀 Starting new connection with fresh token...")
        self.running = True
        asyncio.create_task(self.start())
        
        print("✅ AUTO-RECONNECTION COMPLETE!")
        print("📡 Live data should start flowing within seconds...")
        print("="*80 + "\n")
