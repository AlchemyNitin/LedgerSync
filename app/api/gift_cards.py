from __future__ import annotations

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel, ConfigDict

from app.db.connection import get_connection
from app.domain.gift_cards import (
    GiftCardFrozenError,
    GiftCardNotFoundError,
    get_gift_card,
    issue_or_topup_gift_card,
)
from app.schemas.events import (
    NonEmptyStr,
    StrictNonNegativeMinorInt,
    StrictPositiveMinorInt,
)
from app.schemas.responses import GiftCardResponse

router = APIRouter(tags=["gift-cards"])


class GiftCardIssueRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    card_id: NonEmptyStr
    amount_minor: StrictPositiveMinorInt
    offline_cap_minor: StrictNonNegativeMinorInt | None = None


@router.post(
    "/gift-cards",
    response_model=GiftCardResponse,
    status_code=status.HTTP_200_OK,
)
def upsert_gift_card(request: GiftCardIssueRequest) -> GiftCardResponse:
    """Issue a new gift card or top up an active/depleted gift card."""
    with get_connection() as conn:
        with conn.transaction():
            try:
                row = issue_or_topup_gift_card(
                    conn,
                    card_id=request.card_id,
                    amount_minor=request.amount_minor,
                    offline_cap_minor=request.offline_cap_minor,
                )
            except GiftCardFrozenError as exc:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=str(exc),
                ) from exc
    return GiftCardResponse(**row)


@router.get(
    "/gift-cards/{card_id}",
    response_model=GiftCardResponse,
)
def read_gift_card(card_id: str) -> GiftCardResponse:
    """Fetch gift card balance, offline cap, and overspend metrics."""
    with get_connection() as conn:
        try:
            row = get_gift_card(conn, card_id)
        except GiftCardNotFoundError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            ) from exc
    return GiftCardResponse(**row)
