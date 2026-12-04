from __future__ import annotations

from datetime import date

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel, ConfigDict

from app.db.connection import get_connection
from app.domain.business_day import BusinessDayNotFoundError, close_business_day
from app.domain.gift_cards import configure_store_escrow
from app.schemas.events import StrictNonNegativeMinorInt
from app.schemas.responses import BusinessDayCloseResponse, StoreEscrowResponse

router = APIRouter(tags=["stores"])


class StoreEscrowRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    escrow_budget_minor: StrictNonNegativeMinorInt


@router.post(
    "/stores/{store_id}/business-days/{accounting_date}/close",
    response_model=BusinessDayCloseResponse,
)
def close_store_business_day(
    store_id: str,
    accounting_date: date,
) -> BusinessDayCloseResponse:
    """Close `accounting_date` for `store_id` with snapshot hash and open the next day."""
    with get_connection() as conn:
        with conn.transaction():
            try:
                result = close_business_day(conn, store_id, accounting_date)
            except BusinessDayNotFoundError as exc:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=str(exc),
                ) from exc
    return BusinessDayCloseResponse(**result)


@router.put(
    "/stores/{store_id}/escrow",
    response_model=StoreEscrowResponse,
)
def upsert_store_escrow(
    store_id: str,
    request: StoreEscrowRequest,
) -> StoreEscrowResponse:
    """Configure a store's offline gift-card escrow risk budget."""
    with get_connection() as conn:
        with conn.transaction():
            row = configure_store_escrow(
                conn,
                store_id=store_id,
                escrow_budget_minor=request.escrow_budget_minor,
            )
    return StoreEscrowResponse(**row)
