from datetime import datetime, timezone
import logging
from typing import Any, Dict

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from services.crt_btst_ai import crt_btst_ai_engine

router = APIRouter(prefix="/api/advanced", tags=["Advanced Technical Analysis"])
logger = logging.getLogger(__name__)


class CRTBTSTAIRequest(BaseModel):
    analysis: Dict[str, Any]


@router.post("/crt-btst-ai")
async def get_crt_btst_ai(request: CRTBTSTAIRequest) -> Dict[str, Any]:
    """Return AI enrichment for an existing CRT BTST analysis snapshot."""
    try:
        ai = crt_btst_ai_engine.infer(request.analysis)
        return {"success": True, "data": ai, "timestamp": datetime.now(timezone.utc).isoformat()}
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("[CRT-BTST-AI] Failed to enrich analysis: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail="CRT BTST AI enrichment error") from exc
