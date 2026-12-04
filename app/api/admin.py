from __future__ import annotations

from fastapi import APIRouter

from app.db.connection import get_connection
from app.domain.rebuild import rebuild_daily_sales_summary
from app.schemas.responses import RebuildReadModelsResponse

router = APIRouter(tags=["admin"])


@router.post(
    "/admin/rebuild-read-models",
    response_model=RebuildReadModelsResponse,
)
def rebuild_read_models() -> RebuildReadModelsResponse:
    """Drop and deterministically rebuild daily_sales_summary with SHA-256 verification."""
    with get_connection() as conn:
        result = rebuild_daily_sales_summary(conn)
    return RebuildReadModelsResponse(**result)
