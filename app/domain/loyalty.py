from __future__ import annotations

from datetime import date
from typing import Any

import psycopg
from psycopg.rows import dict_row

from app.domain.ledger import DomainValidationError, mark_event_processed


class LoyaltyAccountNotFoundError(Exception):
    """Raised when a customer has no recorded loyalty account."""


def process_loyalty_event(
    conn: psycopg.Connection,
    event_row: dict[str, Any],
    accounting_date: date,
    is_late_adjustment: bool,
) -> None:
    """Apply an idempotent, commutative PN-Counter CRDT op for loyalty_earn / loyalty_burn."""
    event_type = str(event_row["event_type"])
    if event_type == "loyalty_earn":
        op_type = "EARN"
    elif event_type == "loyalty_burn":
        op_type = "BURN"
    else:
        raise DomainValidationError(f"Unsupported loyalty event_type: {event_type}")

    payload = event_row["payload"]
    customer_id = str(payload["customer_id"])
    points = int(payload["points"])
    if points <= 0:
        raise DomainValidationError(f"Loyalty points must be > 0 (got {points})")

    p_delta = points if op_type == "EARN" else 0
    n_delta = points if op_type == "BURN" else 0

    with conn.cursor(row_factory=dict_row) as cur:
        inserted = cur.execute(
            """
            INSERT INTO loyalty_crdt_ops (event_id, customer_id, op_type, points)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (event_row["event_id"], customer_id, op_type, points),
        ).fetchone()

        if inserted is not None:
            cur.execute(
                """
                INSERT INTO loyalty_accounts (customer_id, p_total, n_total)
                VALUES (%s, %s, %s)
                ON CONFLICT (customer_id) DO UPDATE SET
                    p_total = loyalty_accounts.p_total + EXCLUDED.p_total,
                    n_total = loyalty_accounts.n_total + EXCLUDED.n_total,
                    updated_at = NOW()
                """,
                (customer_id, p_delta, n_delta),
            )

    mark_event_processed(
        conn,
        event_id=event_row["event_id"],
        accounting_date=accounting_date,
        is_late_adjustment=is_late_adjustment,
    )


def get_loyalty_account(conn: psycopg.Connection, customer_id: str) -> dict[str, Any]:
    """Fetch PN-Counter CRDT state and deduplicated op count for `customer_id`."""
    with conn.cursor(row_factory=dict_row) as cur:
        row = cur.execute(
            """
            SELECT
                a.customer_id,
                a.p_total,
                a.n_total,
                a.net_balance,
                a.available_balance,
                COALESCE(ops.op_count, 0)::BIGINT AS op_count,
                a.updated_at
            FROM loyalty_accounts a
            LEFT JOIN (
                SELECT customer_id, COUNT(*)::BIGINT AS op_count
                FROM loyalty_crdt_ops
                GROUP BY customer_id
            ) ops ON ops.customer_id = a.customer_id
            WHERE a.customer_id = %s
            """,
            (customer_id,),
        ).fetchone()

    if row is None:
        raise LoyaltyAccountNotFoundError(
            f"Loyalty account not found for customer_id={customer_id}"
        )
    return row
