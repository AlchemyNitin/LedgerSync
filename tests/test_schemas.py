from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
from uuid import uuid4

import pytest
from hypothesis import given, strategies as st
from pydantic import ValidationError

from app.schemas.events import (
    PG_BIGINT_MAX,
    POS_EVENT_ADAPTER,
    GiftCardRedeemEvent,
    LoyaltyBurnEvent,
    LoyaltyEarnEvent,
    ReturnEvent,
    SaleEvent,
    VoidEvent,
)


def _base_payload(event_type: str) -> dict:
    return {
        "event_id": str(uuid4()),
        "event_type": event_type,
        "store_id": "store-001",
        "terminal_id": "term-01",
        "event_time": datetime(2026, 12, 4, 18, 30, tzinfo=timezone.utc).isoformat(),
        "currency": "USD",
        "is_offline": False,
    }


def test_valid_all_six_event_types() -> None:
    sale_id = str(uuid4())

    sale = POS_EVENT_ADAPTER.validate_python(
        {
            **_base_payload("sale"),
            "event_id": sale_id,
            "subtotal_minor": 1000,
            "tax_minor": 85,
            "total_minor": 1085,
        }
    )
    assert isinstance(sale, SaleEvent)
    assert sale.total_minor == 1085

    ret = POS_EVENT_ADAPTER.validate_python(
        {
            **_base_payload("return"),
            "parent_event_id": sale_id,
            "subtotal_minor": 500,
            "tax_minor": 43,
            "total_minor": 543,
        }
    )
    assert isinstance(ret, ReturnEvent)

    void = POS_EVENT_ADAPTER.validate_python(
        {
            **_base_payload("void"),
            "parent_event_id": sale_id,
            "total_minor": 1085,
            "reason": "Cashier typo",
        }
    )
    assert isinstance(void, VoidEvent)

    gc = POS_EVENT_ADAPTER.validate_python(
        {
            **_base_payload("giftcard_redeem"),
            "card_id": "gc-10001",
            "amount_minor": 2500,
            "sale_event_id": sale_id,
        }
    )
    assert isinstance(gc, GiftCardRedeemEvent)

    earn = POS_EVENT_ADAPTER.validate_python(
        {
            **_base_payload("loyalty_earn"),
            "customer_id": "cust-42",
            "points": 150,
            "sale_event_id": sale_id,
        }
    )
    assert isinstance(earn, LoyaltyEarnEvent)

    burn = POS_EVENT_ADAPTER.validate_python(
        {
            **_base_payload("loyalty_burn"),
            "customer_id": "cust-42",
            "points": 75,
        }
    )
    assert isinstance(burn, LoyaltyBurnEvent)


@given(
    subtotal=st.integers(min_value=0, max_value=10_000_000),
    tax=st.integers(min_value=0, max_value=2_000_000),
)
def test_hypothesis_valid_sale_and_return_totals(subtotal: int, tax: int) -> None:
    total = subtotal + tax
    if total == 0:
        total = 1
        subtotal = 1

    sale = POS_EVENT_ADAPTER.validate_python(
        {
            **_base_payload("sale"),
            "subtotal_minor": subtotal,
            "tax_minor": tax,
            "total_minor": total,
        }
    )
    assert sale.subtotal_minor + sale.tax_minor == sale.total_minor


@pytest.mark.parametrize(
    "bad_value",
    [
        10.0,
        10.5,
        True,
        False,
        "100",
        "10.00",
        Decimal("100"),
        Decimal("10.50"),
        -1,
        0,
        PG_BIGINT_MAX + 1,
    ],
)
def test_rejects_non_exact_int_or_invalid_minor_units(bad_value: object) -> None:
    with pytest.raises(ValidationError):
        POS_EVENT_ADAPTER.validate_python(
            {
                **_base_payload("giftcard_redeem"),
                "card_id": "gc-1",
                "amount_minor": bad_value,
            }
        )

    with pytest.raises(ValidationError):
        POS_EVENT_ADAPTER.validate_python(
            {
                **_base_payload("loyalty_earn"),
                "customer_id": "cust-1",
                "points": bad_value,
            }
        )


def test_rejects_float_in_raw_json() -> None:
    raw = json.dumps(
        {
            **_base_payload("giftcard_redeem"),
            "card_id": "gc-1",
            "amount_minor": 100.0,
        }
    )
    with pytest.raises(ValidationError):
        POS_EVENT_ADAPTER.validate_json(raw)


def test_rejects_sale_total_mismatch() -> None:
    with pytest.raises(ValidationError):
        POS_EVENT_ADAPTER.validate_python(
            {
                **_base_payload("sale"),
                "subtotal_minor": 1000,
                "tax_minor": 50,
                "total_minor": 1051,
            }
        )


def test_rejects_naive_datetime_and_extra_fields_and_bad_currency() -> None:
    with pytest.raises(ValidationError):
        POS_EVENT_ADAPTER.validate_python(
            {
                **_base_payload("sale"),
                "event_time": "2026-12-04T18:30:00",  # naive
                "subtotal_minor": 100,
                "tax_minor": 0,
                "total_minor": 100,
            }
        )

    with pytest.raises(ValidationError):
        POS_EVENT_ADAPTER.validate_python(
            {
                **_base_payload("sale"),
                "subtotal_minor": 100,
                "tax_minor": 0,
                "total_minor": 100,
                "unexpected": "nope",
            }
        )

    with pytest.raises(ValidationError):
        POS_EVENT_ADAPTER.validate_python(
            {
                **_base_payload("sale"),
                "currency": "usd",
                "subtotal_minor": 100,
                "tax_minor": 0,
                "total_minor": 100,
            }
        )


def test_rejects_self_referencing_parent_or_sale_id() -> None:
    same_id = str(uuid4())
    with pytest.raises(ValidationError):
        POS_EVENT_ADAPTER.validate_python(
            {
                **_base_payload("return"),
                "event_id": same_id,
                "parent_event_id": same_id,
                "subtotal_minor": 100,
                "tax_minor": 0,
                "total_minor": 100,
            }
        )

    with pytest.raises(ValidationError):
        POS_EVENT_ADAPTER.validate_python(
            {
                **_base_payload("giftcard_redeem"),
                "event_id": same_id,
                "card_id": "gc-1",
                "amount_minor": 100,
                "sale_event_id": same_id,
            }
        )
