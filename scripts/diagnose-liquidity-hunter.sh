#!/usr/bin/env bash
# Read-only diagnostics. Never arms trading, calls broker APIs, or prints credentials.
set -eu

container="${1:-trading-backend}"
docker inspect --format 'Backend status: {{.State.Status}}; started: {{.State.StartedAt}}
{{range .Mounts}}{{if eq .Destination "/app/.env"}}Backend env source: {{.Source}}{{end}}{{end}}' "$container"
docker exec -i "$container" python - <<'PY'
import json
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from dotenv import dotenv_values
from config import ENV_FILE, get_settings

values = dotenv_values(ENV_FILE)
settings = get_settings()
secrets = [
    value for key, value in list(values.items()) + list(os.environ.items())
    if value and any(part in key.upper() for part in ("KEY", "TOKEN", "SECRET", "PASSWORD"))
]


def safe_error(value):
    text = str(value or "")
    for secret in secrets:
        text = text.replace(secret, "<redacted>")
    return text[:1000]


print("Effective container settings:", json.dumps({
    "LIVE_TRADE_ENABLED": settings.aqte_live_enabled,
    "LIVE_DEPLOYMENT_MODE": os.getenv("LIVE_DEPLOYMENT_MODE", "local"),
    "FORCE_OUTBOUND_IPV4": settings.force_outbound_ipv4,
    "LIVE_STATIC_IP_configured": bool(settings.aqte_live_static_ip),
    "DEBUG": settings.debug,
    "proxy_configured": any(os.getenv(key) for key in (
        "HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "https_proxy", "http_proxy", "all_proxy",
    )),
}))
watched = ("LIVE_TRADE_ENABLED", "LIVE_STATIC_IP", "FORCE_OUTBOUND_IPV4",
           "ZERODHA_API_KEY", "QUANTUMEDGE_AI_ENABLED", "QUANTUMEDGE_ML_MODE")
print("File/container differences (names only):", [
    key for key in watched
    if key in values and key in os.environ and values[key] != os.environ[key]
])
print("Credential presence only:", {
    key: bool(getattr(settings, key.lower()))
    for key in ("ZERODHA_API_KEY", "ZERODHA_API_SECRET", "ZERODHA_ACCESS_TOKEN")
})

root = Path("/app/data/aqte")
live = root / "live.sqlite3"
if live.exists():
    with closing(sqlite3.connect(live.as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        row = db.execute("SELECT payload FROM live_state WHERE id=1").fetchone()
        if row:
            state = json.loads(row[0])
            lane = state.get("quantumedge", {})
            print("Saved execution state:", json.dumps({
                "enabled": lane.get("enabled"), "armed_day": state.get("armed_day"),
                "killed": state.get("killed"), "error": safe_error(lane.get("error")),
            }))
        print("Recent QuantumEdge audit event types:", db.execute(
            "SELECT kind FROM live_audit WHERE kind LIKE 'QUANTUMEDGE_%' ORDER BY id DESC LIMIT 8"
        ).fetchall())
else:
    print("ERROR: live execution journal is missing")

market = root / "aqte.sqlite3"
if market.exists():
    with closing(sqlite3.connect(market.as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        received = db.execute("SELECT MAX(received) FROM aqte_ticks").fetchone()[0]
        print("Latest recorded trading tick age (seconds):",
              round(time.time() - received, 1) if received is not None else "no ticks recorded")
else:
    print("ERROR: trading market-data journal is missing")
print("Journal values are persisted snapshots, not a live process health probe.")
PY
