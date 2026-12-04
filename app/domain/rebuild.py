from __future__ import annotations

from datetime import date
import hashlib
from typing import Any

import psycopg
from psycopg.rows import dict_row


def _format_summary_line(
    *,
    store_id: str,
    accounting_date: date,
    currency: str,
    gross_sales_minor: int,
    returns_minor: int,
    voids_minor: int,
    net_sales_minor: int,
    tax_minor: int,
    giftcard_redeemed_minor: int,
    giftcard_overspend_loss_minor: int,
    late_adjustments_net_minor: int,
    event_count: int,
) -> str:
    return (
        f"{store_id}|{accounting_date.isoformat()}|{currency}|"
        f"{gross_sales_minor}|{returns_minor}|{voids_minor}|{net_sales_minor}|"
        f"{tax_minor}|{giftcard_redeemed_minor}|{giftcard_overspend_loss_minor}|"
        f"{late_adjustments_net_minor}|{event_count}\n"
    )


def compute_store_date_snapshot_hash(
    conn: psycopg.Connection,
    store_id: str,
    accounting_date: date,
) -> str:
    """Compute canonical SHA-256 hash of a single (store_id, accounting_date) summary."""
    with conn.cursor(row_factory=dict_row) as cur:
        row = cur.execute(
            """
            SELECT store_id, accounting_date, currency,
                   gross_sales_minor, returns_minor, voids_minor, net_sales_minor,
                   tax_minor, giftcard_redeemed_minor, giftcard_overspend_loss_minor,
                   late_adjustments_net_minor, event_count
            FROM daily_sales_summary
            WHERE store_id = %s AND accounting_date = %s
            """,
            (store_id, accounting_date),
        ).fetchone()

    if row is None:
        line = _format_summary_line(
            store_id=store_id,
            accounting_date=accounting_date,
            currency="USD",
            gross_sales_minor=0,
            returns_minor=0,
            voids_minor=0,
            net_sales_minor=0,
            tax_minor=0,
            giftcard_redeemed_minor=0,
            giftcard_overspend_loss_minor=0,
            late_adjustments_net_minor=0,
            event_count=0,
        )
    else:
        line = _format_summary_line(**row)

    return hashlib.sha256(line.encode("utf-8")).hexdigest()


def compute_daily_summary_hash(conn: psycopg.Connection) -> str:
    """Compute canonical SHA-256 digest over all daily_sales_summary rows."""
    hasher = hashlib.sha256()
    with conn.cursor(row_factory=dict_row) as cur:
        rows = cur.execute(
            """
            SELECT store_id, accounting_date, currency,
                   gross_sales_minor, returns_minor, voids_minor, net_sales_minor,
                   tax_minor, giftcard_redeemed_minor, giftcard_overspend_loss_minor,
                   late_adjustments_net_minor, event_count
            FROM daily_sales_summary
            ORDER BY store_id, accounting_date, id
            """
        ).fetchall()

    for row in rows:
        hasher.update(_format_summary_line(**row).encode("utf-8"))

    return hasher.hexdigest()


def rebuild_daily_sales_summary(conn: psycopg.Connection) -> dict[str, Any]:
    """Deterministically truncate and rebuild daily_sales_summary from raw_events/ledger."""
    with conn.transaction():
        before_hash = compute_daily_summary_hash(conn)

        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("TRUNCATE TABLE daily_sales_summary RESTART IDENTITY")

            events = cur.execute(
                """
                SELECT
                    r.id,
                    r.event_id,
                    r.event_type,
                    r.store_id,
                    r.accounting_date,
                    r.is_late_adjustment,
                    r.currency,
                    r.payload,
                    p.payload AS parent_payload,
                    COALESCE(loss.overspend_loss_minor, 0) AS overspend_loss_minor
                FROM raw_events r
                LEFT JOIN raw_events p
                    ON p.event_id = r.parent_event_id
                LEFT JOIN (
                    SELECT le.event_id, SUM(ll.debit_minor)::BIGINT AS overspend_loss_minor
                    FROM ledger_entries le
                    JOIN ledger_lines ll ON ll.entry_id = le.id
                    WHERE ll.account_code = 'GIFTCARD_OVERSPEND_LOSS'
                    GROUP BY le.event_id
                ) loss ON loss.event_id = r.event_id
                WHERE r.processing_status = 'PROCESSED'
                  AND r.accounting_date IS NOT NULL
                ORDER BY r.store_id, r.accounting_date, r.id
                """
            ).fetchall()

            aggregates: dict[tuple[str, date], dict[str, Any]] = {}
            for ev in events:
                key = (ev["store_id"], ev["accounting_date"])
                bucket = aggregates.get(key)
                if bucket is None:
                    bucket = {
                        "store_id": ev["store_id"],
                        "accounting_date": ev["accounting_date"],
                        "currency": ev["currency"],
                        "gross_sales_minor": 0,
                        "returns_minor": 0,
                        "voids_minor": 0,
                        "tax_minor": 0,
                        "giftcard_redeemed_minor": 0,
                        "giftcard_overspend_loss_minor": 0,
                        "late_adjustments_net_minor": 0,
                        "event_count": 0,
                    }
                    aggregates[key] = bucket

                payload = ev["payload"]
                ev_type = ev["event_type"]
                is_late = bool(ev["is_late_adjustment"])

                if ev_type == "sale":
                    sub = int(payload["subtotal_minor"])
                    tax = int(payload["tax_minor"])
                    tot = int(payload["total_minor"])
                    bucket["gross_sales_minor"] += sub
                    bucket["tax_minor"] += tax
                    if is_late:
                        bucket["late_adjustments_net_minor"] += tot
                elif ev_type == "return":
                    sub = int(payload["subtotal_minor"])
                    tax = int(payload["tax_minor"])
                    tot = int(payload["total_minor"])
                    bucket["returns_minor"] += sub
                    bucket["tax_minor"] -= tax
                    if is_late:
                        bucket["late_adjustments_net_minor"] -= tot
                elif ev_type == "void":
                    p_payload = ev["parent_payload"]
                    p_sub = int(p_payload["subtotal_minor"])
                    p_tax = int(p_payload["tax_minor"])
                    p_tot = int(p_payload["total_minor"])
                    bucket["voids_minor"] += p_sub
                    bucket["tax_minor"] -= p_tax
                    if is_late:
                        bucket["late_adjustments_net_minor"] -= p_tot
                elif ev_type == "giftcard_redeem":
                    amt = int(payload["amount_minor"])
                    loss = int(ev["overspend_loss_minor"])
                    bucket["giftcard_redeemed_minor"] += amt
                    bucket["giftcard_overspend_loss_minor"] += loss

                bucket["event_count"] += 1

            for key in sorted(aggregates.keys()):
                b = aggregates[key]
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
                    """,
                    (
                        b["store_id"],
                        b["accounting_date"],
                        b["currency"],
                        b["gross_sales_minor"],
                        b["returns_minor"],
                        b["voids_minor"],
                        b["tax_minor"],
                        b["giftcard_redeemed_minor"],
                        b["giftcard_overspend_loss_minor"],
                        b["late_adjustments_net_minor"],
                        b["event_count"],
                    ),
                )

        after_hash = compute_daily_summary_hash(conn)

    return {
        "before_hash": before_hash,
        "after_hash": after_hash,
        "matched": before_hash == after_hash,
        "rows_rebuilt": len(aggregates),
    }
