from __future__ import annotations

from fastapi import APIRouter, Query

from app.db.connection import get_connection
from app.domain.rebuild import create_read_model_snapshot, rebuild_read_models
from app.schemas.responses import RebuildReadModelsResponse, SnapshotCreateResponse

router = APIRouter(tags=["admin"])


@router.post(
    "/admin/snapshots",
    response_model=SnapshotCreateResponse,
)
def create_snapshot() -> SnapshotCreateResponse:
    """Capture a verified read-model snapshot at the latest contiguous processed event."""
    with get_connection() as conn:
        result = create_read_model_snapshot(conn)
    return SnapshotCreateResponse(**result)


@router.post(
    "/admin/rebuild-read-models",
    response_model=RebuildReadModelsResponse,
)
def rebuild_read_models_endpoint(
    use_snapshot: bool = Query(default=False),
) -> RebuildReadModelsResponse:
    """Truncate and deterministically rebuild read models with SHA-256 verification."""
    with get_connection() as conn:
        result = rebuild_read_models(conn, use_snapshot=use_snapshot)
    return RebuildReadModelsResponse(**result)
