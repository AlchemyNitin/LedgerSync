from __future__ import annotations

from datetime import date, datetime
import hashlib
from typing import Any
from uuid import UUID

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

FINANCIAL_EVENT_TYPES = ("sale", "return", "void", "giftcard_redeem")
LOYALTY_EVENT_TYPES = ("loyalty_earn", "loyalty_burn")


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


def _format_loyalty_line(
    *,
    customer_id: str,
    p_total: int,
    n_total: int,
    net_balance: int,
    available_balance: int,
    op_count: int,
) -> str:
    return (
        f"{customer_id}|{p_total}|{n_total}|{net_balance}|"
        f"{available_balance}|{op_count}\n"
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


def compute_loyalty_hash(conn: psycopg.Connection) -> str:
    """Compute canonical SHA-256 digest over all loyalty_accounts and op counts."""
    hasher = hashlib.sha256()
    with conn.cursor(row_factory=dict_row) as cur:
        rows = cur.execute(
            """
            SELECT
                a.customer_id,
                a.p_total,
                a.n_total,
                a.net_balance,
                a.available_balance,
                COALESCE(ops.op_count, 0)::BIGINT AS op_count
            FROM loyalty_accounts a
            LEFT JOIN (
                SELECT customer_id, COUNT(*)::BIGINT AS op_count
                FROM loyalty_crdt_ops
                GROUP BY customer_id
            ) ops ON ops.customer_id = a.customer_id
            ORDER BY a.customer_id
            """
        ).fetchall()

    for row in rows:
        hasher.update(_format_loyalty_line(**row).encode("utf-8"))

    return hasher.hexdigest()


def _aggregate_financial_events(
    conn: psycopg.Connection,
    *,
    min_id_exclusive: int = 0,
    max_id_inclusive: int | None = None,
) -> tuple[dict[tuple[str, date], dict[str, Any]], int]:
    with conn.cursor(row_factory=dict_row) as cur:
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
              AND r.event_type = ANY(%s)
              AND r.id > %s
              AND (%s::BIGINT IS NULL OR r.id <= %s::BIGINT)
            ORDER BY r.store_id, r.accounting_date, r.id
            """,
            (list(FINANCIAL_EVENT_TYPES), min_id_exclusive, max_id_inclusive, max_id_inclusive),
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

    return aggregates, len(events)


def _aggregate_loyalty_events(
    conn: psycopg.Connection,
    *,
    min_id_exclusive: int = 0,
    max_id_inclusive: int | None = None,
) -> tuple[dict[str, dict[str, int]], list[dict[str, Any]], int]:
    with conn.cursor(row_factory=dict_row) as cur:
        events = cur.execute(
            """
            SELECT
                r.id,
                r.event_id,
                r.event_type,
                r.payload,
                COALESCE(r.processed_at, r.ingested_time) AS applied_at
            FROM raw_events r
            WHERE r.processing_status = 'PROCESSED'
              AND r.event_type = ANY(%s)
              AND r.id > %s
              AND (%s::BIGINT IS NULL OR r.id <= %s::BIGINT)
            ORDER BY r.id
            """,
            (list(LOYALTY_EVENT_TYPES), min_id_exclusive, max_id_inclusive, max_id_inclusive),
        ).fetchall()

    accounts: dict[str, dict[str, int]] = {}
    ops: list[dict[str, Any]] = []
    for ev in events:
        payload = ev["payload"]
        customer_id = str(payload["customer_id"])
        points = int(payload["points"])
        op_type = "EARN" if ev["event_type"] == "loyalty_earn" else "BURN"

        acct = accounts.get(customer_id)
        if acct is None:
            acct = {"p_total": 0, "n_total": 0, "op_count": 0}
            accounts[customer_id] = acct

        if op_type == "EARN":
            acct["p_total"] += points
        else:
            acct["n_total"] += points
        acct["op_count"] += 1

        ops.append(
            {
                "event_id": ev["event_id"],
                "customer_id": customer_id,
                "op_type": op_type,
                "points": points,
                "applied_at": ev["applied_at"],
            }
        )

    return accounts, ops, len(events)


def _upsert_daily_summary_buckets(
    conn: psycopg.Connection,
    aggregates: dict[tuple[str, date], dict[str, Any]],
) -> None:
    if not aggregates:
        return
    with conn.cursor() as cur:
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


def _upsert_loyalty_buckets(
    conn: psycopg.Connection,
    accounts: dict[str, dict[str, int]],
    ops: list[dict[str, Any]],
) -> None:
    with conn.cursor() as cur:
        for op in ops:
            cur.execute(
                """
                INSERT INTO loyalty_crdt_ops (event_id, customer_id, op_type, points, applied_at)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (
                    op["event_id"],
                    op["customer_id"],
                    op["op_type"],
                    op["points"],
                    op["applied_at"],
                ),
            )

        for customer_id in sorted(accounts.keys()):
            a = accounts[customer_id]
            cur.execute(
                """
                INSERT INTO loyalty_accounts (customer_id, p_total, n_total)
                VALUES (%s, %s, %s)
                ON CONFLICT (customer_id) DO UPDATE SET
                    p_total = loyalty_accounts.p_total + EXCLUDED.p_total,
                    n_total = loyalty_accounts.n_total + EXCLUDED.n_total,
                    updated_at = NOW()
                """,
                (customer_id, a["p_total"], a["n_total"]),
            )


def create_read_model_snapshot(conn: psycopg.Connection) -> dict[str, Any]:
    """Capture a verified read-model snapshot at the latest contiguous processed raw_events.id."""
    with conn.transaction():
        with conn.cursor(row_factory=dict_row) as cur:
            in_flight = cur.execute(
                """
                SELECT MIN(id) AS min_id
                FROM raw_events
                WHERE processing_status IN ('PENDING', 'PARKED_ORPHAN')
                """
            ).fetchone()
            min_in_flight = in_flight["min_id"] if in_flight is not None else None

            if min_in_flight is not None:
                cutoff_row = cur.execute(
                    """
                    SELECT COALESCE(MAX(id), 0) AS cutoff_id
                    FROM raw_events
                    WHERE processing_status = 'PROCESSED'
                      AND id < %s
                    """,
                    (min_in_flight,),
                ).fetchone()
            else:
                cutoff_row = cur.execute(
                    """
                    SELECT COALESCE(MAX(id), 0) AS cutoff_id
                    FROM raw_events
                    WHERE processing_status = 'PROCESSED'
                    """
                ).fetchone()
            assert cutoff_row is not None
            last_raw_event_id = int(cutoff_row["cutoff_id"])

        fin_agg, _ = _aggregate_financial_events(
            conn, min_id_exclusive=0, max_id_inclusive=last_raw_event_id
        )
        loyalty_accounts, loyalty_ops, _ = _aggregate_loyalty_events(
            conn, min_id_exclusive=0, max_id_inclusive=last_raw_event_id
        )

        daily_hasher = hashlib.sha256()
        daily_summary_rows: list[dict[str, Any]] = []
        for key in sorted(fin_agg.keys()):
            b = fin_agg[key]
            net_sales = b["gross_sales_minor"] - b["returns_minor"] - b["voids_minor"]
            daily_hasher.update(
                _format_summary_line(
                    store_id=b["store_id"],
                    accounting_date=b["accounting_date"],
                    currency=b["currency"],
                    gross_sales_minor=b["gross_sales_minor"],
                    returns_minor=b["returns_minor"],
                    voids_minor=b["voids_minor"],
                    net_sales_minor=net_sales,
                    tax_minor=b["tax_minor"],
                    giftcard_redeemed_minor=b["giftcard_redeemed_minor"],
                    giftcard_overspend_loss_minor=b["giftcard_overspend_loss_minor"],
                    late_adjustments_net_minor=b["late_adjustments_net_minor"],
                    event_count=b["event_count"],
                ).encode("utf-8")
            )
            daily_summary_rows.append(
                {
                    **b,
                    "accounting_date": b["accounting_date"].isoformat(),
                }
            )

        loyalty_hasher = hashlib.sha256()
        loyalty_account_rows: list[dict[str, Any]] = []
        for customer_id in sorted(loyalty_accounts.keys()):
            a = loyalty_accounts[customer_id]
            net_bal = a["p_total"] - a["n_total"]
            avail_bal = max(0, net_bal)
            loyalty_hasher.update(
                _format_loyalty_line(
                    customer_id=customer_id,
                    p_total=a["p_total"],
                    n_total=a["n_total"],
                    net_balance=net_bal,
                    available_balance=avail_bal,
                    op_count=a["op_count"],
                ).encode("utf-8")
            )
            loyalty_account_rows.append(
                {
                    "customer_id": customer_id,
                    "p_total": a["p_total"],
                    "n_total": a["n_total"],
                }
            )

        loyalty_op_rows = [
            {
                "event_id": str(op["event_id"]),
                "customer_id": op["customer_id"],
                "op_type": op["op_type"],
                "points": op["points"],
                "applied_at": op["applied_at"].isoformat(),
            }
            for op in loyalty_ops
        ]

        daily_summary_hash = daily_hasher.hexdigest()
        loyalty_hash = loyalty_hasher.hexdigest()

        with conn.cursor(row_factory=dict_row) as cur:
            inserted = cur.execute(
                """
                INSERT INTO read_model_snapshots (
                    last_raw_event_id,
                    daily_summary_hash,
                    loyalty_hash,
                    daily_summary_rows,
                    loyalty_account_rows,
                    loyalty_op_rows
                ) VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING id, last_raw_event_id, daily_summary_hash, loyalty_hash, created_at
                """,
                (
                    last_raw_event_id,
                    daily_summary_hash,
                    loyalty_hash,
                    Jsonb(daily_summary_rows),
                    Jsonb(loyalty_account_rows),
                    Jsonb(loyalty_op_rows),
                ),
            ).fetchone()
            assert inserted is not None

    return {
        "snapshot_id": inserted["id"],
        "last_raw_event_id": inserted["last_raw_event_id"],
        "daily_summary_hash": inserted["daily_summary_hash"],
        "loyalty_hash": inserted["loyalty_hash"],
        "daily_summary_rows_count": len(daily_summary_rows),
        "loyalty_accounts_count": len(loyalty_account_rows),
        "created_at": inserted["created_at"],
    }


def rebuild_read_models(
    conn: psycopg.Connection,
    *,
    use_snapshot: bool = False,
) -> dict[str, Any]:
    """Truncate and deterministically rebuild daily_sales_summary and loyalty read models."""
    with conn.transaction():
        before_daily_hash = compute_daily_summary_hash(conn)
        before_loyalty_hash = compute_loyalty_hash(conn)

        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "TRUNCATE TABLE daily_sales_summary, loyalty_crdt_ops, loyalty_accounts RESTART IDENTITY"
            )

            min_id_exclusive = 0
            used_snapshot_id: int | None = None
            snapshot_last_raw_event_id: int | None = None

            if use_snapshot:
                snap = cur.execute(
                    """
                    SELECT id, last_raw_event_id, daily_summary_rows,
                           loyalty_account_rows, loyalty_op_rows
                    FROM read_model_snapshots
                    ORDER BY id DESC
                    LIMIT 1
                    """
                ).fetchone()
                if snap is not None:
                    used_snapshot_id = int(snap["id"])
                    snapshot_last_raw_event_id = int(snap["last_raw_event_id"])
                    min_id_exclusive = snapshot_last_raw_event_id

                    snap_daily = {
                        (r["store_id"], date.fromisoformat(r["accounting_date"])): {
                            **r,
                            "accounting_date": date.fromisoformat(r["accounting_date"]),
                        }
                        for r in snap["daily_summary_rows"]
                    }
                    _upsert_daily_summary_buckets(conn, snap_daily)

                    snap_accts = {
                        r["customer_id"]: {
                            "p_total": int(r["p_total"]),
                            "n_total": int(r["n_total"]),
                        }
                        for r in snap["loyalty_account_rows"]
                    }
                    snap_ops = [
                        {
                            "event_id": UUID(op["event_id"]),
                            "customer_id": op["customer_id"],
                            "op_type": op["op_type"],
                            "points": int(op["points"]),
                            "applied_at": datetime.fromisoformat(op["applied_at"]),
                        }
                        for op in snap["loyalty_op_rows"]
                    ]
                    _upsert_loyalty_buckets(conn, snap_accts, snap_ops)

        fin_agg, fin_count = _aggregate_financial_events(
            conn, min_id_exclusive=min_id_exclusive
        )
        _upsert_daily_summary_buckets(conn, fin_agg)

        loyalty_accts, loyalty_ops, loyalty_count = _aggregate_loyalty_events(
            conn, min_id_exclusive=min_id_exclusive
        )
        _upsert_loyalty_buckets(conn, loyalty_accts, loyalty_ops)

        after_daily_hash = compute_daily_summary_hash(conn)
        after_loyalty_hash = compute_loyalty_hash(conn)

        with conn.cursor(row_factory=dict_row) as cur:
            daily_cnt = cur.execute(
                "SELECT COUNT(*) AS cnt FROM daily_sales_summary"
            ).fetchone()["cnt"]
            loyalty_cnt = cur.execute(
                "SELECT COUNT(*) AS cnt FROM loyalty_accounts"
            ).fetchone()["cnt"]

    matched = (
        before_daily_hash == after_daily_hash
        and before_loyalty_hash == after_loyalty_hash
    )
    return {
        "before_hash": before_daily_hash,
        "after_hash": after_daily_hash,
        "before_daily_summary_hash": before_daily_hash,
        "after_daily_summary_hash": after_daily_hash,
        "before_loyalty_hash": before_loyalty_hash,
        "after_loyalty_hash": after_loyalty_hash,
        "matched": matched,
        "rows_rebuilt": int(daily_cnt),
        "loyalty_accounts_rebuilt": int(loyalty_cnt),
        "used_snapshot_id": used_snapshot_id,
        "snapshot_last_raw_event_id": snapshot_last_raw_event_id,
        "replayed_events_count": fin_count + loyalty_count,
    }


def rebuild_daily_sales_summary(conn: psycopg.Connection) -> dict[str, Any]:
    """Backward-compatible wrapper performing a full read-model rebuild."""
    return rebuild_read_models(conn, use_snapshot=False)
