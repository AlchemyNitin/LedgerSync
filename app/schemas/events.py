from __future__ import annotations

from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StrictBool,
    StringConstraints,
    TypeAdapter,
    model_validator,
)

PG_BIGINT_MAX = 9_223_372_036_854_775_807


def _require_exact_int(value: Any) -> int:
    """Reject floats, booleans, Decimals, and strings so minor units never drift."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"Monetary/point quantities must be exact integers; got {type(value).__name__}"
        )
    return value


StrictPositiveMinorInt = Annotated[
    int,
    BeforeValidator(_require_exact_int),
    Field(gt=0, le=PG_BIGINT_MAX),
]
StrictNonNegativeMinorInt = Annotated[
    int,
    BeforeValidator(_require_exact_int),
    Field(ge=0, le=PG_BIGINT_MAX),
]
StrictPositivePoints = Annotated[
    int,
    BeforeValidator(_require_exact_int),
    Field(gt=0, le=PG_BIGINT_MAX),
]

NonEmptyStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=64)]
CurrencyCode = Annotated[
    str,
    StringConstraints(strip_whitespace=True, pattern=r"^[A-Z]{3}$"),
]


class BasePosEvent(BaseModel):
    """Shared envelope fields for all immutable POS events."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: UUID
    store_id: NonEmptyStr
    terminal_id: NonEmptyStr
    event_time: AwareDatetime
    currency: CurrencyCode = "USD"
    is_offline: StrictBool = False


class SaleEvent(BasePosEvent):
    event_type: Literal["sale"]
    subtotal_minor: StrictNonNegativeMinorInt
    tax_minor: StrictNonNegativeMinorInt = 0
    total_minor: StrictPositiveMinorInt

    @model_validator(mode="after")
    def _validate_totals(self) -> SaleEvent:
        if self.subtotal_minor + self.tax_minor != self.total_minor:
            raise ValueError(
                "subtotal_minor + tax_minor must equal total_minor "
                f"({self.subtotal_minor} + {self.tax_minor} != {self.total_minor})"
            )
        return self


class ReturnEvent(BasePosEvent):
    event_type: Literal["return"]
    parent_event_id: UUID
    subtotal_minor: StrictNonNegativeMinorInt
    tax_minor: StrictNonNegativeMinorInt = 0
    total_minor: StrictPositiveMinorInt

    @model_validator(mode="after")
    def _validate_return(self) -> ReturnEvent:
        if self.parent_event_id == self.event_id:
            raise ValueError("parent_event_id cannot equal event_id")
        if self.subtotal_minor + self.tax_minor != self.total_minor:
            raise ValueError(
                "subtotal_minor + tax_minor must equal total_minor "
                f"({self.subtotal_minor} + {self.tax_minor} != {self.total_minor})"
            )
        return self


class VoidEvent(BasePosEvent):
    event_type: Literal["void"]
    parent_event_id: UUID
    total_minor: StrictPositiveMinorInt
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)] | None = None

    @model_validator(mode="after")
    def _validate_void(self) -> VoidEvent:
        if self.parent_event_id == self.event_id:
            raise ValueError("parent_event_id cannot equal event_id")
        return self


class GiftCardRedeemEvent(BasePosEvent):
    event_type: Literal["giftcard_redeem"]
    card_id: NonEmptyStr
    amount_minor: StrictPositiveMinorInt
    sale_event_id: UUID | None = None

    @model_validator(mode="after")
    def _validate_sale_ref(self) -> GiftCardRedeemEvent:
        if self.sale_event_id is not None and self.sale_event_id == self.event_id:
            raise ValueError("sale_event_id cannot equal event_id")
        return self


class LoyaltyEarnEvent(BasePosEvent):
    event_type: Literal["loyalty_earn"]
    customer_id: NonEmptyStr
    points: StrictPositivePoints
    sale_event_id: UUID | None = None

    @model_validator(mode="after")
    def _validate_sale_ref(self) -> LoyaltyEarnEvent:
        if self.sale_event_id is not None and self.sale_event_id == self.event_id:
            raise ValueError("sale_event_id cannot equal event_id")
        return self


class LoyaltyBurnEvent(BasePosEvent):
    event_type: Literal["loyalty_burn"]
    customer_id: NonEmptyStr
    points: StrictPositivePoints
    sale_event_id: UUID | None = None

    @model_validator(mode="after")
    def _validate_sale_ref(self) -> LoyaltyBurnEvent:
        if self.sale_event_id is not None and self.sale_event_id == self.event_id:
            raise ValueError("sale_event_id cannot equal event_id")
        return self


PosEvent = Annotated[
    SaleEvent
    | ReturnEvent
    | VoidEvent
    | GiftCardRedeemEvent
    | LoyaltyEarnEvent
    | LoyaltyBurnEvent,
    Field(discriminator="event_type"),
]

POS_EVENT_ADAPTER: TypeAdapter[PosEvent] = TypeAdapter(PosEvent)
