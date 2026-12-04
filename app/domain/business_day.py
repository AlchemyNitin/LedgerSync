from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from typing import Any

import psycopg
from psycopg.rows import dict_row

from app.config import get_settings
from app.domain.rebuild import compute_store_date_snapshot_hash


class BusinessDayNotFoundError(Exception):
    """Raised when attempting to close an uninitialized business day."""


def business_date_for_timestamp(ts: datetime, cutoff_hour: int = 2) -> date:
    """Map a timezone-aware timestamp to its logical business date given the 02:00 cutoff."""
    return (ts.astimezone(timezone.utc) - timedelta(hours=cutoff_hour)).date()


def cutoff_at_for_date(accounting_date: date, cutoff_hour: int = 2) -> datetime:
    """Return the exclusive 02:00 UTC cutoff timestamp ending `accounting_date`."""
    return datetime.combine(
        accounting_date + timedelta(days=1),
        time(hour=cutoff_hour, tzinfo=timezone.utc),
    )


def close_business_day(
    conn: psycopg.Connection,
    store_id: str,
    accounting_date: date,
) -> dict[str, Any]:
    """Close `accounting_date` for `store_id` with a snapshot hash and open the next day."""
    settings = get_settings()
    cutoff_hour = settings.business_day_cutoff_hour
    next_date = accounting_date + timedelta(days=1)

    with conn.cursor(row_factory=dict_row) as cur:
        day_row = cur.execute(
            """
            SELECT id, store_id, accounting_date, status, cutoff_at,
                   closed_at, closed_snapshot_hash
            FROM business_days
            WHERE store_id = %s AND accounting_date = %s
            FOR UPDATE
            """,
            (store_id, accounting_date),
        ).fetchone()

        if day_row is None:
            raise BusinessDayNotFoundError(
                f"No business_day found for store_id={store_id} accounting_date={accounting_date}"
            )

        if day_row["status"] == "CLOSED":
            return {
                "store_id": store_id,
                "accounting_date": accounting_date,
                "status": "CLOSED",
                "closed_at": day_row["closed_at"],
                "closed_snapshot_hash": day_row["closed_snapshot_hash"],
                "next_accounting_date": next_date,
                "already_closed": True,
            }

        snapshot_hash = compute_store_date_snapshot_hash(conn, store_id, accounting_date)
        updated = cur.execute(
            """
            UPDATE business_days
            SET status = 'CLOSED',
                closed_at = NOW(),
                closed_snapshot_hash = %s
            WHERE id = %s
            RETURNING closed_at
            """,
            (snapshot_hash, day_row["id"]),
        ).fetchone()
        assert updated is not None

        cur.execute(
            """
            INSERT INTO business_days (store_id, accounting_date, status, cutoff_at)
            VALUES (%s, %s, 'OPEN', %s)
            ON CONFLICT (store_id, accounting_date) DO NOTHING
            """,
            (store_id, next_date, cutoff_at_for_date(next_date, cutoff_hour)),
        )

    return {
        "store_id": store_id,
        "accounting_date": accounting_date,
        "status": "CLOSED",
        "closed_at": updated["closed_at"],
        "closed_snapshot_hash": snapshot_hash,
        "next_accounting_date": next_date,
        "already_closed": False,
    }


def resolve_open_business_day(
    conn: psycopg.Connection,
    store_id: str,
    event_time: datetime,
    ingested_time: datetime | None = None,
) -> tuple[date, bool]:
    """Return `(accounting_date, is_late_adjustment)` for `store_id`.

    - Initializes the store's first OPEN day if none exists.
    - Rolls over any open day whose 02:00 `cutoff_at` has been reached/passed by
      `event_time`, sealing its snapshot hash and opening the next day.
    - Marks events whose logical `event_time` business date is earlier than the
      currently OPEN day as `is_late_adjustment = True`.
    """
    settings = get_settings()
    cutoff_hour = settings.business_day_cutoff_hour
    event_biz_date = business_date_for_timestamp(event_time, cutoff_hour)

    with conn.cursor(row_factory=dict_row) as cur:
        open_day = cur.execute(
            """
            SELECT accounting_date, cutoff_at
            FROM business_days
            WHERE store_id = %s AND status = 'OPEN'
            FOR UPDATE
            """,
            (store_id,),
        ).fetchone()

        if open_day is None:
            cur.execute(
                """
                INSERT INTO business_days (store_id, accounting_date, status, cutoff_at)
                VALUES (%s, %s, 'OPEN', %s)
                ON CONFLICT (store_id) WHERE status = 'OPEN' DO NOTHING
                """,
                (
                    store_id,
                    event_biz_date,
                    cutoff_at_for_date(event_biz_date, cutoff_hour),
                ),
            )
            open_day = cur.execute(
                """
                SELECT accounting_date, cutoff_at
                FROM business_days
                WHERE store_id = %s AND status = 'OPEN'
                FOR UPDATE
                """,
                (store_id,),
            ).fetchone()
            assert open_day is not None

        while event_time >= open_day["cutoff_at"]:
            close_business_day(conn, store_id, open_day["accounting_date"])
            open_day = cur.execute(
                """
                SELECT accounting_date, cutoff_at
                FROM business_days
                WHERE store_id = %s AND status = 'OPEN'
                FOR UPDATE
                """,
                (store_id,),
            ).fetchone()
            assert open_day is not None

        open_date: date = open_day["accounting_date"]
        is_late_adjustment = event_biz_date < open_date
        return open_date, is_late_adjustment
