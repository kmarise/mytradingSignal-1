"""Main FastAPI application entry point (production safe)."""

# Silence TensorFlow / oneDNN logs in case any optional dep pulls TF in.
# (Project uses numpy softmax fallback — these vars also prevent oneDNN init noise.)
import os as _os
_os.environ.setdefault("TF_CPP_MIN_LOG_LEVEL", "3")
_os.environ.setdefault("TF_ENABLE_ONEDNN_OPTS", "0")
_os.environ.setdefault("GRPC_VERBOSITY", "ERROR")
_os.environ.setdefault("GLOG_minloglevel", "3")

# ── Outbound IP family control (env-configurable, production safe) ──────────
# FORCE_OUTBOUND_IPV4=true (default) resolves outbound hosts to IPv4 only so
# broker API calls (Zerodha Kite) always egress via the IPv4 address that is
# whitelisted in the Kite developer console. Dual-stack hosts otherwise prefer
# IPv6, which rotates and triggers "IP ... is not allowed to place orders".
# Set FORCE_OUTBOUND_IPV4=false on IPv6-only infrastructure.
# Load .env FIRST so the flag is honoured from the backend .env file, not
# only from process/OS environment variables.
try:
    from dotenv import load_dotenv as _load_dotenv
    _load_dotenv(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), ".env"))
except ImportError:
    pass
if _os.getenv("FORCE_OUTBOUND_IPV4", "true").strip().lower() in ("1", "true", "yes", "on"):
    import socket as _socket

    _orig_getaddrinfo = _socket.getaddrinfo

    def _ipv4_preferred_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):  # noqa: A002
        if family in (0, _socket.AF_UNSPEC):
            try:
                return _orig_getaddrinfo(host, port, _socket.AF_INET, type, proto, flags)
            except _socket.gaierror:
                # Host has no A record (IPv6-only service) — fall back to the
                # original resolver instead of breaking the connection.
                return _orig_getaddrinfo(host, port, family, type, proto, flags)
        return _orig_getaddrinfo(host, port, family, type, proto, flags)

    _socket.getaddrinfo = _ipv4_preferred_getaddrinfo

from services.kite_request_pacing import install_kite_request_pacing

install_kite_request_pacing()

import asyncio
import logging
import sqlite3
import time
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlparse
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

from config import get_settings
from services.websocket_manager import manager
from services.market_feed import MarketFeedService
from services.cache import CacheService
from services.token_watcher import start_token_watcher
from services.auth_state_machine import auth_state_manager

from routers import (
    auth,
    market,
    health,
    analysis,
    advanced_analysis,
    token_status,
    system_health,
    user_analytics,
    app_access,
)
from routers.chart_intelligence import http_router as chart_intel_http, ws_router as chart_intel_ws
from routers.order_flow import http_router as order_flow_http, ws_router as order_flow_ws
from routers.quantumedge import router as quantumedge_http
from routers.fii_dii import router as fii_dii_router, ws_router as fii_dii_ws

# Windows console fix already applied in config/__init__.py

settings = get_settings()
logger = logging.getLogger("mytradingsignal")

market_feed: MarketFeedService | None = None
BACKEND_DIR = Path(__file__).resolve().parent

# Rate limiter — use a dedicated empty config file so slowapi does not
# re-read backend/.env with platform-default encoding on Windows.
limiter = Limiter(
    key_func=get_remote_address,
    default_limits=["60/minute"],
    config_filename=str(BACKEND_DIR / ".slowapi.env"),
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager — ultra-fast startup.

    Strategy: yield ASAP so HTTP requests are accepted immediately.
    Heavy services boot in a background task after yield.
    """
    global market_feed
    settings = get_settings()

    print("⚡ FastAPI starting...")
    # ── Quick env validation (sync, instant) ──────────────────────────
    validation_errors = []
    if not settings.zerodha_api_key:
        validation_errors.append("❌ ZERODHA_API_KEY is not set")
    if not settings.zerodha_api_secret:
        validation_errors.append("❌ ZERODHA_API_SECRET is not set")
    if not settings.jwt_secret or settings.jwt_secret == "change-this-in-production":
        validation_errors.append("❌ JWT_SECRET is not set or using default value")
    if not settings.redis_url:
        validation_errors.append("⚠️  REDIS_URL not set — in-memory cache active")
    if validation_errors:
        for error in validation_errors:
            print(f"  {error}")
    else:
        print("✅ Config OK")

    # ── Auth check (sync, instant) ────────────────────────────────────
    auth_state_manager.force_recheck()
    is_auth = auth_state_manager.is_authenticated
    print(f"🔐 Auth: {'✅ Authenticated' if is_auth else '⚠️ Not authenticated — login via UI'}")

    # ── Minimum init: cache + market feed (instant — in-memory cache) ─
    from services.unified_auth_service import unified_auth

    cache = CacheService()
    await cache.connect()
    print("✅ Cache ready")

    market_feed = MarketFeedService(cache, manager)

    # Token watcher (file system monitor — instant)
    token_observer = start_token_watcher(market_feed, unified_auth)

    # ── Variables shared with shutdown ────────────────────────────────
    scheduler = None
    feed_task = None
    _bg_boot: asyncio.Task | None = None

    async def _boot_services():
        """Boot all heavy services in background AFTER server is accepting requests."""
        nonlocal scheduler, feed_task

        from services.engine_events import get_engine_event_service
        try:
            await get_engine_event_service().start()
        except (OSError, sqlite3.Error, ValueError, TimeoutError):
            logger.exception("AQTE live event stream unavailable")

        async def start_aqte_core():
            from services.aqte_service import get_aqte_service

            try:
                await get_aqte_service().start()
            except (OSError, ValueError, TypeError, KeyError, sqlite3.Error):
                logger.exception("AQTE unavailable; existing dashboard services will continue")
            from services.aqte_live import get_live_service
            try:
                await get_live_service().start()
            except (OSError, ValueError, TypeError, KeyError, sqlite3.Error):
                logger.exception("AQTE live controller unavailable; real trading remains blocked")
                get_live_service().release_owner()

        # Auth monitor
        await unified_auth.start_auto_refresh_monitor()

        # All services in parallel
        async def start_scheduler():
            nonlocal scheduler, feed_task
            await start_aqte_core()
            if settings.enable_scheduler:
                from services.market_hours_scheduler import get_scheduler
                scheduler = get_scheduler(market_feed)
                await scheduler.start()
                print("⏰ Scheduler: ON")
            else:
                feed_task = asyncio.create_task(market_feed.start())
                print("🧪 Feed: immediate start")

        async def restore_candles():
            # Non-critical disk I/O; do not delay core feed availability.
            try:
                from services.candle_backup_service import CandleBackupService
                await CandleBackupService.restore_all_symbols(cache)
            except Exception:
                pass

        async def start_chart_intelligence():
            try:
                from services.chart_intelligence_service import get_chart_intelligence_service
                await get_chart_intelligence_service().start()
                print("📈 Chart Intelligence: ON")
            except Exception as exc:
                logger.error("Chart Intelligence service failed to start: %s", exc, exc_info=True)

        async def start_algorithm_context():
            try:
                from services.aqte_confirmation_service import get_aqte_confirmation_service
                from services.global_indices_service import get_global_indices_service
                from services.smc_service import get_smc_service

                asyncio.create_task(get_aqte_confirmation_service().start())
                await get_smc_service().start()
                await get_global_indices_service().start()
                print("🧠 Algorithm context: ON")
            except Exception as exc:
                logger.error("Algorithm context services failed to start: %s", exc, exc_info=True)

        async def refresh_futures_tokens():
            # Self-heal monthly futures token rotation in .env (fallback source
            # for services reading settings.*_fut_token; live feed resolves
            # its own tokens via ContractManager on connect).
            # Runs in a worker thread: the updater makes blocking Kite HTTP
            # calls (instruments dump) that must not stall the event loop.
            try:
                from services.auto_futures_updater import check_and_update_futures_on_startup

                def _run_sync() -> None:
                    asyncio.run(check_and_update_futures_on_startup())

                await asyncio.to_thread(_run_sync)
            except Exception as exc:
                logger.error("Futures token auto-update failed: %s", exc, exc_info=True)

        # Fast local mode: bring core feed online first, then defer optional heavy services.
        if settings.fast_startup_mode:
            print("⚡ FAST_STARTUP_MODE=ON - starting core services first")
            await start_scheduler()

            # Give backend + frontend a short quiet window for faster first render in dev.
            await asyncio.sleep(2)

            await asyncio.gather(
                restore_candles(),
                start_algorithm_context(),
                start_chart_intelligence(),
                refresh_futures_tokens(),
            )
        else:
            await asyncio.gather(
                start_scheduler(),
                restore_candles(),
                start_algorithm_context(),
                start_chart_intelligence(),
                refresh_futures_tokens(),
            )
        print("🚀 All services READY")

    # 🔥 Fire background boot — server starts accepting HTTP immediately
    _bg_boot = asyncio.create_task(_boot_services())

    print("🚀 Backend accepting requests (services booting in background...)")
    yield

    # Shutdown
    print("🛑 Backend shutting down...")

    # Wait for background boot to finish (if still running) before cleanup
    if _bg_boot and not _bg_boot.done():
        try:
            await asyncio.wait_for(_bg_boot, timeout=5)
        except (asyncio.TimeoutError, Exception):
            _bg_boot.cancel()

    # 📦 Backup candle data to disk before shutdown
    try:
        from services.candle_backup_service import CandleBackupService
        await CandleBackupService.backup_all_symbols(cache)
        print("✅ Candle data backed up to disk")
    except Exception as e:
        print(f"⚠️  Candle backup on shutdown failed: {e}")
    
    # Stop Chart Intelligence Service
    try:
        from services.chart_intelligence_service import get_chart_intelligence_service
        await get_chart_intelligence_service().stop()
    except Exception:
        pass

    try:
        from services.aqte_confirmation_service import get_aqte_confirmation_service
        from services.global_indices_service import get_global_indices_service
        from services.smc_service import get_smc_service

        await get_aqte_confirmation_service().stop()
        await get_smc_service().stop()
        await get_global_indices_service().stop()
    except Exception:
        logger.exception("Algorithm context shutdown failed")

    # Stop unified auth monitor
    from services.unified_auth_service import unified_auth
    await unified_auth.stop_auto_refresh_monitor()
    
    if scheduler:
        await scheduler.stop()
    from services.aqte_live import get_live_service
    from services.aqte_service import get_aqte_service

    await get_live_service().stop()
    if market_feed:
        await market_feed.stop()
    aqte_service = get_aqte_service()
    await aqte_service.stop()
    from services.engine_events import get_engine_event_service
    await get_engine_event_service().stop()
    if feed_task:
        feed_task.cancel()

    token_observer.stop()
    token_observer.join()
    await cache.disconnect()
    print("👋 Shutdown complete")


app = FastAPI(
    title="MyDailyTradingSignals API",
    description="Real-time trading dashboard backend",
    version="1.0.0",
    lifespan=lifespan,
)

# Rate limiting
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# CORS — custom middleware for reliable localhost support
# Keep explicit production origin, and always allow localhost dev origins.
_cors_base = {
    "https://mydailytradesignals.com",
    "http://localhost:3000",
    "http://127.0.0.1:3000",
    "http://localhost:3001",
    "http://127.0.0.1:3001",
}
# Also merge any extra origins from config (includes frontend_url + any CORS_ORIGINS env)
for _o in settings.cors_origins_list:
    _cors_base.add(_o)
_cors_origins = list(_cors_base)
_cors_origin_lookup = {origin.rstrip("/").lower() for origin in _cors_origins}


def _is_subdomain_origin_allowed(origin: str) -> bool:
    """Allow secure subdomains of configured production domains.

    This handles real-world host variants like w.example.com/www.example.com
    while still requiring HTTPS and the same registrable base domain.
    """
    try:
        parsed_origin = urlparse(origin)
    except Exception:
        return False

    if parsed_origin.scheme != "https" or not parsed_origin.hostname:
        return False

    origin_host = parsed_origin.hostname.lower()

    for allowed in _cors_origins:
        try:
            parsed_allowed = urlparse(allowed)
        except Exception:
            continue

        if parsed_allowed.scheme != "https" or not parsed_allowed.hostname:
            continue

        allowed_host = parsed_allowed.hostname.lower()
        if origin_host == allowed_host or origin_host.endswith(f".{allowed_host}"):
            return True

    return False


def _is_origin_allowed(origin: str | None) -> bool:
    if not origin:
        return False
    normalized = origin.rstrip("/").lower()
    if normalized in _cors_origin_lookup:
        return True
    return _is_subdomain_origin_allowed(normalized)

print(f"🔧 CORS origins loaded: {_cors_origins}")


@app.middleware("http")
async def cors_middleware(request: Request, call_next):
    origin = request.headers.get("origin")
    origin_allowed = _is_origin_allowed(origin)
    
    # Handle preflight OPTIONS
    if request.method == "OPTIONS" and origin:
        if origin_allowed:
            return JSONResponse(
                content="OK",
                status_code=200,
                headers={
                    "Access-Control-Allow-Origin": origin,
                    "Access-Control-Allow-Methods": "GET, POST, PUT, DELETE, OPTIONS, PATCH, HEAD",
                    "Access-Control-Allow-Headers": request.headers.get("access-control-request-headers", "*"),
                    "Access-Control-Allow-Credentials": "true",
                    "Access-Control-Max-Age": "600",
                },
            )
        else:
            return JSONResponse(content="Disallowed CORS origin", status_code=400)
    
    # Handle simple/actual requests
    response = await call_next(request)
    # Precise server clock for live-trading freshness gates. Uvicorn caches Date for ~1 s
    # (observed up to 1.7 s behind), which made fresh AQTE status flicker as stale.
    response.headers["X-Server-Time"] = f"{time.time():.3f}"
    if origin and origin_allowed:
        response.headers["Access-Control-Allow-Origin"] = origin
        response.headers["Access-Control-Allow-Credentials"] = "true"
        response.headers["Access-Control-Expose-Headers"] = "Date, X-Server-Time"
        response.headers["Vary"] = "Origin"
    return response

# ── Global exception handler — prevents stack trace leaks ────────────
@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    """Catch unhandled exceptions and return safe JSON response."""
    logger.error("Unhandled error on %s %s: %s", request.method, request.url.path, exc, exc_info=True)
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"},
    )

# Routers
app.include_router(health.router, tags=["Health"])
app.include_router(system_health.router, prefix="/api/system", tags=["System Health"])
app.include_router(token_status.router, tags=["Token Status"])
app.include_router(auth.router, prefix="/api/auth", tags=["Authentication"])
app.include_router(user_analytics.router, prefix="/api/analytics", tags=["User Analytics"])
app.include_router(app_access.router, prefix="/api/app-access", tags=["App Access"])

# ✅ IMPORTANT: keep WS router clean
app.include_router(market.router, prefix="/ws", tags=["Market Data"])

app.include_router(analysis.router, tags=["Analysis"])
app.include_router(advanced_analysis.router, tags=["Advanced Technical Analysis"])

# 📈 Chart Intelligence
app.include_router(chart_intel_ws,   prefix="/ws",  tags=["Chart Intelligence"])
app.include_router(chart_intel_http, prefix="/api", tags=["Chart Intelligence"])
app.include_router(order_flow_ws,   prefix="/ws",  tags=["Order Flow"])
app.include_router(order_flow_http, prefix="/api", tags=["Order Flow"])

# 💸 FII / DII real flow (NSE-sourced)
app.include_router(fii_dii_ws, prefix="/ws", tags=["FII / DII"])
app.include_router(fii_dii_router, prefix="/api", tags=["FII / DII"])
# 🔭 Market Intelligence Observatory
app.include_router(quantumedge_http)


@app.get("/")
async def root():
    return {
        "name": "MyDailyTradingSignals API",
        "status": "running",
        "version": "1.0.0",
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host=settings.host,
        port=settings.port,
        reload=settings.debug,
        proxy_headers=True,   # ✅ IMPORTANT FOR MOBILE
    )
