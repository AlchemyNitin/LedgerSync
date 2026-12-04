from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from app.domain.business_day import resolve_open_business_day
from app.domain.ledger import (
    DomainValidationError,
    mark_event_failed,
    process_return_or_void,
)


def acquire_parent_sale_lock(conn: psycopg.Connection, sale_event_id: UUID) -> None:
    """Serialize parent sale processing and orphan parking/resolution per sale UUID."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (str(sale_event_id),),
        )


def get_processed_parent_sale(
    conn: psycopg.Connection, parent_event_id: UUID
) -> dict[str, Any] | None:
    """Return locked parent sale if processed, None if absent/unprocessed, or raise if invalid type."""
    with conn.cursor(row_factory=dict_row) as cur:
        parent = cur.execute(
            """
            SELECT id, event_id, event_type, store_id, terminal_id, parent_event_id,
                   currency, is_offline, event_time, ingested_time,
                   accounting_date, processing_status, payload
            FROM raw_events
            WHERE event_id = %s
            FOR UPDATE
            """,
            (parent_event_id,),
        ).fetchone()

    if parent is None:
        return None
    if parent["event_type"] != "sale":
        raise DomainValidationError(
            f"parent_event_id {parent_event_id} must reference a 'sale', "
            f"got '{parent['event_type']}'"
        )
    if parent["processing_status"] != "PROCESSED":
        return None
    return parent


def park_orphan(
    conn: psycopg.Connection,
    event_row: dict[str, Any],
    expiry_hours: int = 48,
) -> None:
    """Park an out-of-order return/void until its parent sale arrives."""
    expires_at = event_row["ingested_time"] + timedelta(hours=expiry_hours)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO orphan_events (
                event_id, parent_event_id, event_type, store_id,
                status, event_time, ingested_time, expires_at
            ) VALUES (%s, %s, %s, %s, 'PENDING_PARENT', %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (
                event_row["event_id"],
                event_row["parent_event_id"],
                event_row["event_type"],
                event_row["store_id"],
                event_row["event_time"],
                event_row["ingested_time"],
                expires_at,
            ),
        )
        cur.execute(
            """
            UPDATE raw_events
            SET processing_status = 'PARKED_ORPHAN'
            WHERE event_id = %s
            """,
            (event_row["event_id"],),
        )


def resolve_orphans_for_sale(
    conn: psycopg.Connection,
    sale_row: dict[str, Any],
) -> int:
    """Resolve all PENDING_PARENT children referencing `sale_row` in deterministic order."""
    sale_id = sale_row["event_id"]
    with conn.cursor(row_factory=dict_row) as cur:
        orphans = cur.execute(
            """
            SELECT r.id, r.event_id, r.event_type, r.store_id, r.terminal_id,
                   r.parent_event_id, r.currency, r.is_offline, r.event_time,
                   r.ingested_time, r.payload
            FROM orphan_events o
            JOIN raw_events r ON r.event_id = o.event_id
            WHERE o.parent_event_id = %s
              AND o.status = 'PENDING_PARENT'
            ORDER BY o.event_time, o.ingested_time, o.id
            FOR UPDATE OF o, r
            """,
            (sale_id,),
        ).fetchall()

    resolved_count = 0
    for child in orphans:
        try:
            with conn.transaction():
                acct_date, is_late = resolve_open_business_day(
                    conn,
                    child["store_id"],
                    child["event_time"],
                    child["ingested_time"],
                )
                process_return_or_void(
                    conn,
                    child,
                    sale_row,
                    accounting_date=acct_date,
                    is_late_adjustment=is_late,
                )
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE orphan_events
                        SET status = 'RESOLVED',
                            resolved_at = NOW(),
                            resolved_by_event_id = %s,
                            updated_at = NOW()
                        WHERE event_id = %s
                        """,
                        (sale_id, child["event_id"]),
                    )
            resolved_count += 1
        except DomainValidationError as exc:
            mark_event_failed(conn, event_id=child["event_id"], error_reason=str(exc))
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE orphan_events
                    SET status = 'REJECTED',
                        updated_at = NOW()
                    WHERE event_id = %s
                    """,
                    (child["event_id"],),
                )

    return resolved_count


def expire_stale_orphans(
    conn: psycopg.Connection,
    as_of: datetime | None = None,
) -> int:
    """Transition PENDING_PARENT orphans past expires_at to EXPIRED_FOR_REVIEW."""
    with conn.cursor(row_factory=dict_row) as cur:
        expired_rows = cur.execute(
            """
            UPDATE orphan_events
            SET status = 'EXPIRED_FOR_REVIEW',
                updated_at = NOW()
            WHERE status = 'PENDING_PARENT'
              AND expires_at <= COALESCE(%s, NOW())
            RETURNING event_id
            """,
            (as_of,),
        ).fetchall()

        if not expired_rows:
            return 0

        expired_ids = [r["event_id"] for r in expired_rows]
        cur.execute(
            """
            UPDATE raw_events
            SET processing_status = 'EXPIRED_FOR_REVIEW',
                processed_at = NOW()
            WHERE event_id = ANY(%s)
              AND processing_status = 'PARKED_ORPHAN'
            """,
            (expired_ids,),
        )
        return len(expired_ids)
