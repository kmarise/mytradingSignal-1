"""Analysis endpoint used by the Live Market Indices cards."""

import logging

from fastapi import APIRouter

from config import get_settings
from services.cache import get_redis
from services.instant_analysis import get_all_instant_analysis

router = APIRouter(prefix="/api/analysis", tags=["analysis"])
settings = get_settings()
logger = logging.getLogger(__name__)

SYMBOL_MAPPING = {
    "NIFTY": {"name": "NIFTY 50"},
    "BANKNIFTY": {"name": "NIFTY BANK"},
    "SENSEX": {"name": "BSE SENSEX"},
}


@router.get("/analyze/all")
async def analyze_all_symbols():
    """Return the live analysis used by the dashboard."""
    try:
        cache = await get_redis()
        results = await get_all_instant_analysis(cache)
        for symbol, result in results.items():
            if symbol in SYMBOL_MAPPING:
                result["symbol_name"] = SYMBOL_MAPPING[symbol]["name"]

        if any(result.get("indicators", {}).get("price", 0) > 0 for result in results.values()):
            return results

        from services.zerodha_direct_analysis import get_zerodha_analysis

        return get_zerodha_analysis().analyze_all()
    except Exception:
        logger.exception("Live market analysis unavailable")
        return {}
