from __future__ import annotations

from datetime import date
from typing import Any
from uuid import UUID

import psycopg
from psycopg.rows import dict_row


class DomainValidationError(Exception):
    """Raised when a syntactically valid event violates ledger/domain invariants."""


class AccountCode:
    CASH_CLEARING = "CASH_CLEARING"
    SALES_REVENUE = "SALES_REVENUE"
    TAX_PAYABLE = "TAX_PAYABLE"
    RETURNS_CONTRA = "RETURNS_CONTRA"
    GIFTCARD_LIABILITY = "GIFTCARD_LIABILITY"
    GIFTCARD_OVERSPEND_LOSS = "GIFTCARD_OVERSPEND_LOSS"
    GIFTCARD_CLEARING = "GIFTCARD_CLEARING"


def _post_journal_entry(
    conn: psycopg.Connection,
    *,
    event_id: UUID,
    store_id: str,
    accounting_date: date,
    event_type: str,
    is_adjustment: bool,
    currency: str,
    lines: list[tuple[str, int, int]],
) -> int:
    """Insert a balanced ledger_entries header and its ledger_lines."""
    non_zero_lines = [
        (acct, debit, credit)
        for acct, debit, credit in lines
        if debit > 0 or credit > 0
    ]
    if len(non_zero_lines) < 2:
        raise DomainValidationError(
            f"Ledger entry for event {event_id} has fewer than 2 non-zero lines"
        )

    with conn.cursor(row_factory=dict_row) as cur:
        entry = cur.execute(
            """
            INSERT INTO ledger_entries (
                event_id, store_id, accounting_date, event_type, is_adjustment, currency
            ) VALUES (%s, %s, %s, %s, %s, %s)
            RETURNING id
            """,
            (event_id, store_id, accounting_date, event_type, is_adjustment, currency),
        ).fetchone()
        assert entry is not None
        entry_id: int = entry["id"]

        for acct, debit, credit in non_zero_lines:
            cur.execute(
                """
                INSERT INTO ledger_lines (entry_id, account_code, debit_minor, credit_minor)
                VALUES (%s, %s, %s, %s)
                """,
                (entry_id, acct, debit, credit),
            )
    return entry_id


def _upsert_daily_sales_summary(
    conn: psycopg.Connection,
    *,
    store_id: str,
    accounting_date: date,
    currency: str,
    gross_sales_delta: int = 0,
    returns_delta: int = 0,
    voids_delta: int = 0,
    tax_delta: int = 0,
    giftcard_redeemed_delta: int = 0,
    giftcard_overspend_loss_delta: int = 0,
    late_adjustments_delta: int = 0,
    event_count_delta: int = 1,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO daily_sales_summary (
                store_id,
                accounting_date,
                currency,
                gross_sales_minor,
                returns_minor,
                voids_minor,
                tax_minor,
                giftcard_redeemed_minor,
                giftcard_overspend_loss_minor,
                late_adjustments_net_minor,
                event_count
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (store_id, accounting_date) DO UPDATE SET
                gross_sales_minor = daily_sales_summary.gross_sales_minor + EXCLUDED.gross_sales_minor,
                returns_minor = daily_sales_summary.returns_minor + EXCLUDED.returns_minor,
                voids_minor = daily_sales_summary.voids_minor + EXCLUDED.voids_minor,
                tax_minor = daily_sales_summary.tax_minor + EXCLUDED.tax_minor,
                giftcard_redeemed_minor = daily_sales_summary.giftcard_redeemed_minor + EXCLUDED.giftcard_redeemed_minor,
                giftcard_overspend_loss_minor = daily_sales_summary.giftcard_overspend_loss_minor + EXCLUDED.giftcard_overspend_loss_minor,
                late_adjustments_net_minor = daily_sales_summary.late_adjustments_net_minor + EXCLUDED.late_adjustments_net_minor,
                event_count = daily_sales_summary.event_count + EXCLUDED.event_count,
                updated_at = NOW()
            """,
            (
                store_id,
                accounting_date,
                currency,
                gross_sales_delta,
                returns_delta,
                voids_delta,
                tax_delta,
                giftcard_redeemed_delta,
                giftcard_overspend_loss_delta,
                late_adjustments_delta,
                event_count_delta,
            ),
        )


def mark_event_processed(
    conn: psycopg.Connection,
    *,
    event_id: UUID,
    accounting_date: date,
    is_late_adjustment: bool,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE raw_events
            SET processing_status = 'PROCESSED',
                accounting_date = %s,
                is_late_adjustment = %s,
                processed_at = NOW(),
                error_reason = NULL
            WHERE event_id = %s
            """,
            (accounting_date, is_late_adjustment, event_id),
        )


def mark_event_failed(
    conn: psycopg.Connection,
    *,
    event_id: UUID,
    error_reason: str,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE raw_events
            SET processing_status = 'FAILED',
                error_reason = %s,
                processed_at = NOW()
            WHERE event_id = %s
            """,
            (error_reason[:500], event_id),
        )


def process_sale(
    conn: psycopg.Connection,
    event_row: dict[str, Any],
    accounting_date: date,
    is_late_adjustment: bool,
) -> int:
    """Post double-entry lines for a sale event and update daily_sales_summary."""
    payload = event_row["payload"]
    subtotal_minor = int(payload["subtotal_minor"])
    tax_minor = int(payload["tax_minor"])
    total_minor = int(payload["total_minor"])

    lines: list[tuple[str, int, int]] = [
        (AccountCode.CASH_CLEARING, total_minor, 0),
    ]
    if subtotal_minor > 0:
        lines.append((AccountCode.SALES_REVENUE, 0, subtotal_minor))
    if tax_minor > 0:
        lines.append((AccountCode.TAX_PAYABLE, 0, tax_minor))

    entry_id = _post_journal_entry(
        conn,
        event_id=event_row["event_id"],
        store_id=event_row["store_id"],
        accounting_date=accounting_date,
        event_type="sale",
        is_adjustment=is_late_adjustment,
        currency=event_row["currency"],
        lines=lines,
    )
    _upsert_daily_sales_summary(
        conn,
        store_id=event_row["store_id"],
        accounting_date=accounting_date,
        currency=event_row["currency"],
        gross_sales_delta=subtotal_minor,
        tax_delta=tax_minor,
        late_adjustments_delta=total_minor if is_late_adjustment else 0,
    )
    mark_event_processed(
        conn,
        event_id=event_row["event_id"],
        accounting_date=accounting_date,
        is_late_adjustment=is_late_adjustment,
    )
    return entry_id


def process_return_or_void(
    conn: psycopg.Connection,
    event_row: dict[str, Any],
    parent_sale_row: dict[str, Any],
    accounting_date: date,
    is_late_adjustment: bool,
) -> int:
    """Validate and post double-entry reversal for a return or void event."""
    if event_row["store_id"] != parent_sale_row["store_id"]:
        raise DomainValidationError(
            f"Store mismatch: child store {event_row['store_id']} != "
            f"parent store {parent_sale_row['store_id']}"
        )
    if event_row["currency"] != parent_sale_row["currency"]:
        raise DomainValidationError(
            f"Currency mismatch: child {event_row['currency']} != "
            f"parent {parent_sale_row['currency']}"
        )

    parent_id = parent_sale_row["event_id"]
    parent_payload = parent_sale_row["payload"]
    parent_subtotal = int(parent_payload["subtotal_minor"])
    parent_tax = int(parent_payload["tax_minor"])
    parent_total = int(parent_payload["total_minor"])

    with conn.cursor(row_factory=dict_row) as cur:
        existing_children = cur.execute(
            """
            SELECT event_type, payload
            FROM raw_events
            WHERE parent_event_id = %s
              AND processing_status = 'PROCESSED'
            FOR UPDATE
            """,
            (parent_id,),
        ).fetchall()

    if any(ch["event_type"] == "void" for ch in existing_children):
        raise DomainValidationError(f"Parent sale {parent_id} is already voided")

    child_type = event_row["event_type"]
    child_payload = event_row["payload"]

    if child_type == "void":
        if existing_children:
            raise DomainValidationError(
                f"Cannot void sale {parent_id}: returns already processed against it"
            )
        void_total = int(child_payload["total_minor"])
        if void_total != parent_total:
            raise DomainValidationError(
                f"Void total_minor ({void_total}) != parent sale total_minor ({parent_total})"
            )

        lines: list[tuple[str, int, int]] = []
        if parent_subtotal > 0:
            lines.append((AccountCode.SALES_REVENUE, parent_subtotal, 0))
        if parent_tax > 0:
            lines.append((AccountCode.TAX_PAYABLE, parent_tax, 0))
        lines.append((AccountCode.CASH_CLEARING, 0, parent_total))

        entry_id = _post_journal_entry(
            conn,
            event_id=event_row["event_id"],
            store_id=event_row["store_id"],
            accounting_date=accounting_date,
            event_type="void",
            is_adjustment=is_late_adjustment,
            currency=event_row["currency"],
            lines=lines,
        )
        _upsert_daily_sales_summary(
            conn,
            store_id=event_row["store_id"],
            accounting_date=accounting_date,
            currency=event_row["currency"],
            voids_delta=parent_subtotal,
            tax_delta=-parent_tax,
            late_adjustments_delta=-parent_total if is_late_adjustment else 0,
        )
    elif child_type == "return":
        ret_subtotal = int(child_payload["subtotal_minor"])
        ret_tax = int(child_payload["tax_minor"])
        ret_total = int(child_payload["total_minor"])

        cum_subtotal = sum(int(ch["payload"]["subtotal_minor"]) for ch in existing_children)
        cum_tax = sum(int(ch["payload"]["tax_minor"]) for ch in existing_children)
        cum_total = sum(int(ch["payload"]["total_minor"]) for ch in existing_children)

        if (
            cum_total + ret_total > parent_total
            or cum_subtotal + ret_subtotal > parent_subtotal
            or cum_tax + ret_tax > parent_tax
        ):
            raise DomainValidationError(
                f"Cumulative returns exceed parent sale {parent_id} "
                f"(cumulative={cum_total}, requested={ret_total}, sale={parent_total})"
            )

        lines = []
        if ret_subtotal > 0:
            lines.append((AccountCode.RETURNS_CONTRA, ret_subtotal, 0))
        if ret_tax > 0:
            lines.append((AccountCode.TAX_PAYABLE, ret_tax, 0))
        lines.append((AccountCode.CASH_CLEARING, 0, ret_total))

        entry_id = _post_journal_entry(
            conn,
            event_id=event_row["event_id"],
            store_id=event_row["store_id"],
            accounting_date=accounting_date,
            event_type="return",
            is_adjustment=is_late_adjustment,
            currency=event_row["currency"],
            lines=lines,
        )
        _upsert_daily_sales_summary(
            conn,
            store_id=event_row["store_id"],
            accounting_date=accounting_date,
            currency=event_row["currency"],
            returns_delta=ret_subtotal,
            tax_delta=-ret_tax,
            late_adjustments_delta=-ret_total if is_late_adjustment else 0,
        )
    else:
        raise DomainValidationError(f"Unsupported child event_type: {child_type}")

    mark_event_processed(
        conn,
        event_id=event_row["event_id"],
        accounting_date=accounting_date,
        is_late_adjustment=is_late_adjustment,
    )
    return entry_id
