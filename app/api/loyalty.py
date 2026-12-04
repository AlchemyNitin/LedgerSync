from __future__ import annotations

from fastapi import APIRouter, HTTPException, status

from app.db.connection import get_connection
from app.domain.loyalty import LoyaltyAccountNotFoundError, get_loyalty_account
from app.schemas.responses import LoyaltyAccountResponse

router = APIRouter(tags=["loyalty"])


@router.get(
    "/loyalty/{customer_id}",
    response_model=LoyaltyAccountResponse,
)
def read_loyalty_account(customer_id: str) -> LoyaltyAccountResponse:
    """Return PN-Counter CRDT loyalty balance and deduplicated operation count."""
    with get_connection() as conn:
        try:
            row = get_loyalty_account(conn, customer_id)
        except LoyaltyAccountNotFoundError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            ) from exc
    return LoyaltyAccountResponse(**row)
