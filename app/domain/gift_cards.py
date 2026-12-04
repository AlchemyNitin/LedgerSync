from __future__ import annotations

from datetime import date
from typing import Any

import psycopg
from psycopg.rows import dict_row

from app.config import get_settings
from app.domain.ledger import (
    AccountCode,
    DomainValidationError,
    _post_journal_entry,
    _upsert_daily_sales_summary,
    mark_event_processed,
)


class GiftCardNotFoundError(Exception):
    """Raised when a gift card does not exist."""


class GiftCardFrozenError(Exception):
    """Raised when attempting to top up a FROZEN gift card."""


def issue_or_topup_gift_card(
    conn: psycopg.Connection,
    *,
    card_id: str,
    amount_minor: int,
    offline_cap_minor: int | None = None,
) -> dict[str, Any]:
    """Issue a new gift card or top up an existing ACTIVE/DEPLETED gift card."""
    settings = get_settings()
    cap = (
        offline_cap_minor
        if offline_cap_minor is not None
        else settings.default_offline_card_cap_minor
    )
    initial_status = "ACTIVE" if amount_minor > 0 else "DEPLETED"

    with conn.cursor(row_factory=dict_row) as cur:
        inserted = cur.execute(
            """
            INSERT INTO gift_cards (card_id, balance_minor, offline_cap_minor, status)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (card_id) DO NOTHING
            RETURNING card_id, balance_minor, offline_cap_minor, overspend_total_minor,
                      status, version, created_at, updated_at
            """,
            (card_id, amount_minor, cap, initial_status),
        ).fetchone()
        if inserted is not None:
            return inserted

        existing = cur.execute(
            """
            SELECT card_id, balance_minor, offline_cap_minor, overspend_total_minor,
                   status, version
            FROM gift_cards
            WHERE card_id = %s
            FOR UPDATE
            """,
            (card_id,),
        ).fetchone()
        assert existing is not None

        if existing["status"] == "FROZEN":
            raise GiftCardFrozenError(f"Gift card {card_id} is FROZEN")

        new_balance = int(existing["balance_minor"]) + amount_minor
        new_status = "ACTIVE" if new_balance > 0 else existing["status"]
        updated_cap = offline_cap_minor if offline_cap_minor is not None else existing["offline_cap_minor"]

        updated = cur.execute(
            """
            UPDATE gift_cards
            SET balance_minor = %s,
                offline_cap_minor = %s,
                status = %s,
                version = version + 1,
                updated_at = NOW()
            WHERE card_id = %s
            RETURNING card_id, balance_minor, offline_cap_minor, overspend_total_minor,
                      status, version, created_at, updated_at
            """,
            (new_balance, updated_cap, new_status, card_id),
        ).fetchone()
        assert updated is not None
        return updated


def get_gift_card(conn: psycopg.Connection, card_id: str) -> dict[str, Any]:
    """Fetch a gift card's current state."""
    with conn.cursor(row_factory=dict_row) as cur:
        row = cur.execute(
            """
            SELECT card_id, balance_minor, offline_cap_minor, overspend_total_minor,
                   status, version, created_at, updated_at
            FROM gift_cards
            WHERE card_id = %s
            """,
            (card_id,),
        ).fetchone()
    if row is None:
        raise GiftCardNotFoundError(f"Gift card {card_id} not found")
    return row


def configure_store_escrow(
    conn: psycopg.Connection,
    *,
    store_id: str,
    escrow_budget_minor: int,
) -> dict[str, Any]:
    """Create or update a store's offline gift-card escrow budget."""
    with conn.cursor(row_factory=dict_row) as cur:
        row = cur.execute(
            """
            INSERT INTO store_gift_card_escrow (store_id, escrow_budget_minor)
            VALUES (%s, %s)
            ON CONFLICT (store_id) DO UPDATE SET
                escrow_budget_minor = EXCLUDED.escrow_budget_minor,
                updated_at = NOW()
            RETURNING store_id, escrow_budget_minor, escrow_used_minor,
                      overspend_loss_minor, updated_at
            """,
            (store_id, escrow_budget_minor),
        ).fetchone()
        assert row is not None
        return row


def process_giftcard_redeem(
    conn: psycopg.Connection,
    event_row: dict[str, Any],
    accounting_date: date,
    is_late_adjustment: bool,
) -> int:
    """Process an online (exact) or offline (bounded escrow) gift-card redemption."""
    payload = event_row["payload"]
    card_id = str(payload["card_id"])
    amount_minor = int(payload["amount_minor"])
    is_offline = bool(event_row["is_offline"])
    store_id = str(event_row["store_id"])
    currency = str(event_row["currency"])

    if not is_offline:
        return _process_online_redeem(
            conn,
            event_row=event_row,
            card_id=card_id,
            amount_minor=amount_minor,
            store_id=store_id,
            currency=currency,
            accounting_date=accounting_date,
            is_late_adjustment=is_late_adjustment,
        )

    return _process_offline_redeem(
        conn,
        event_row=event_row,
        card_id=card_id,
        amount_minor=amount_minor,
        store_id=store_id,
        currency=currency,
        accounting_date=accounting_date,
        is_late_adjustment=is_late_adjustment,
    )


def _process_online_redeem(
    conn: psycopg.Connection,
    *,
    event_row: dict[str, Any],
    card_id: str,
    amount_minor: int,
    store_id: str,
    currency: str,
    accounting_date: date,
    is_late_adjustment: bool,
) -> int:
    with conn.cursor(row_factory=dict_row) as cur:
        card = cur.execute(
            """
            SELECT card_id, balance_minor, status
            FROM gift_cards
            WHERE card_id = %s
            FOR UPDATE
            """,
            (card_id,),
        ).fetchone()

        if card is None:
            raise DomainValidationError(f"Gift card {card_id} not found")
        if card["status"] != "ACTIVE":
            raise DomainValidationError(
                f"Gift card {card_id} is {card['status']}; cannot redeem online"
            )

        balance = int(card["balance_minor"])
        if balance < amount_minor:
            raise DomainValidationError(
                f"Insufficient balance on gift card {card_id} "
                f"(balance={balance}, requested={amount_minor})"
            )

        new_balance = balance - amount_minor
        new_status = "DEPLETED" if new_balance == 0 else "ACTIVE"
        cur.execute(
            """
            UPDATE gift_cards
            SET balance_minor = %s,
                status = %s,
                version = version + 1,
                updated_at = NOW()
            WHERE card_id = %s
            """,
            (new_balance, new_status, card_id),
        )

    entry_id = _post_journal_entry(
        conn,
        event_id=event_row["event_id"],
        store_id=store_id,
        accounting_date=accounting_date,
        event_type="giftcard_redeem",
        is_adjustment=is_late_adjustment,
        currency=currency,
        lines=[
            (AccountCode.GIFTCARD_LIABILITY, amount_minor, 0),
            (AccountCode.GIFTCARD_CLEARING, 0, amount_minor),
        ],
    )
    _upsert_daily_sales_summary(
        conn,
        store_id=store_id,
        accounting_date=accounting_date,
        currency=currency,
        giftcard_redeemed_delta=amount_minor,
    )
    mark_event_processed(
        conn,
        event_id=event_row["event_id"],
        accounting_date=accounting_date,
        is_late_adjustment=is_late_adjustment,
    )
    return entry_id


def _process_offline_redeem(
    conn: psycopg.Connection,
    *,
    event_row: dict[str, Any],
    card_id: str,
    amount_minor: int,
    store_id: str,
    currency: str,
    accounting_date: date,
    is_late_adjustment: bool,
) -> int:
    settings = get_settings()

    with conn.cursor(row_factory=dict_row) as cur:
        # Ensure escrow & per-(store, card) usage rows exist before locking
        cur.execute(
            """
            INSERT INTO store_gift_card_escrow (store_id, escrow_budget_minor)
            VALUES (%s, %s)
            ON CONFLICT (store_id) DO NOTHING
            """,
            (store_id, settings.default_store_escrow_budget_minor),
        )
        cur.execute(
            """
            INSERT INTO store_card_offline_usage (store_id, card_id, offline_spent_minor)
            VALUES (%s, %s, 0)
            ON CONFLICT (store_id, card_id) DO NOTHING
            """,
            (store_id, card_id),
        )

        # Canonical lock order: store_gift_card_escrow -> gift_cards -> store_card_offline_usage
        escrow = cur.execute(
            """
            SELECT store_id, escrow_budget_minor, escrow_used_minor, overspend_loss_minor
            FROM store_gift_card_escrow
            WHERE store_id = %s
            FOR UPDATE
            """,
            (store_id,),
        ).fetchone()
        assert escrow is not None

        card = cur.execute(
            """
            SELECT card_id, balance_minor, offline_cap_minor, overspend_total_minor, status
            FROM gift_cards
            WHERE card_id = %s
            FOR UPDATE
            """,
            (card_id,),
        ).fetchone()
        if card is None:
            raise DomainValidationError(f"Gift card {card_id} not found")
        if card["status"] == "FROZEN":
            raise DomainValidationError(f"Gift card {card_id} is FROZEN")

        usage = cur.execute(
            """
            SELECT offline_spent_minor
            FROM store_card_offline_usage
            WHERE store_id = %s AND card_id = %s
            FOR UPDATE
            """,
            (store_id, card_id),
        ).fetchone()
        assert usage is not None

        offline_spent = int(usage["offline_spent_minor"])
        offline_cap = int(card["offline_cap_minor"])
        if offline_spent + amount_minor > offline_cap:
            raise DomainValidationError(
                f"Offline card cap exceeded for store={store_id} card={card_id} "
                f"(spent={offline_spent}, requested={amount_minor}, cap={offline_cap})"
            )

        escrow_used = int(escrow["escrow_used_minor"])
        escrow_budget = int(escrow["escrow_budget_minor"])
        if escrow_used + amount_minor > escrow_budget:
            raise DomainValidationError(
                f"Store offline escrow budget exceeded for store={store_id} "
                f"(used={escrow_used}, requested={amount_minor}, budget={escrow_budget})"
            )

        balance = int(card["balance_minor"])
        covered_minor = min(balance, amount_minor)
        deficit_minor = amount_minor - covered_minor
        new_balance = balance - covered_minor
        new_status = "DEPLETED" if new_balance == 0 else card["status"]

        cur.execute(
            """
            UPDATE store_gift_card_escrow
            SET escrow_used_minor = escrow_used_minor + %s,
                overspend_loss_minor = overspend_loss_minor + %s,
                updated_at = NOW()
            WHERE store_id = %s
            """,
            (amount_minor, deficit_minor, store_id),
        )
        cur.execute(
            """
            UPDATE gift_cards
            SET balance_minor = %s,
                overspend_total_minor = overspend_total_minor + %s,
                status = %s,
                version = version + 1,
                updated_at = NOW()
            WHERE card_id = %s
            """,
            (new_balance, deficit_minor, new_status, card_id),
        )
        cur.execute(
            """
            UPDATE store_card_offline_usage
            SET offline_spent_minor = offline_spent_minor + %s,
                updated_at = NOW()
            WHERE store_id = %s AND card_id = %s
            """,
            (amount_minor, store_id, card_id),
        )

    lines: list[tuple[str, int, int]] = []
    if covered_minor > 0:
        lines.append((AccountCode.GIFTCARD_LIABILITY, covered_minor, 0))
    if deficit_minor > 0:
        lines.append((AccountCode.GIFTCARD_OVERSPEND_LOSS, deficit_minor, 0))
    lines.append((AccountCode.GIFTCARD_CLEARING, 0, amount_minor))

    entry_id = _post_journal_entry(
        conn,
        event_id=event_row["event_id"],
        store_id=store_id,
        accounting_date=accounting_date,
        event_type="giftcard_redeem",
        is_adjustment=is_late_adjustment,
        currency=currency,
        lines=lines,
    )
    _upsert_daily_sales_summary(
        conn,
        store_id=store_id,
        accounting_date=accounting_date,
        currency=currency,
        giftcard_redeemed_delta=amount_minor,
        giftcard_overspend_loss_delta=deficit_minor,
    )
    mark_event_processed(
        conn,
        event_id=event_row["event_id"],
        accounting_date=accounting_date,
        is_late_adjustment=is_late_adjustment,
    )
    return entry_id
