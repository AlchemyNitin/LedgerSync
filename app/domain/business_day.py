from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone

import psycopg
from psycopg.rows import dict_row

from app.config import get_settings


def resolve_open_business_day(
    conn: psycopg.Connection,
    store_id: str,
    event_time: datetime,
    ingested_time: datetime | None = None,
) -> tuple[date, bool]:
    """Return `(accounting_date, is_late_adjustment)` for `store_id`.

    Phase 2 (Level 1): Guarantees an OPEN business_days row exists for the store
    (enforcing uq_business_days_one_open_per_store). Phase 3 extends this helper
    with the 02:00 cutoff rollover and late-adjustment tagging.
    """
    settings = get_settings()
    with conn.cursor(row_factory=dict_row) as cur:
        open_day = cur.execute(
            """
            SELECT accounting_date
            FROM business_days
            WHERE store_id = %s AND status = 'OPEN'
            FOR UPDATE
            """,
            (store_id,),
        ).fetchone()
        if open_day is not None:
            return open_day["accounting_date"], False

        target_date = event_time.astimezone(timezone.utc).date()
        cutoff_at = datetime.combine(
            target_date + timedelta(days=1),
            time(hour=settings.business_day_cutoff_hour, tzinfo=timezone.utc),
        )
        cur.execute(
            """
            INSERT INTO business_days (store_id, accounting_date, status, cutoff_at)
            VALUES (%s, %s, 'OPEN', %s)
            ON CONFLICT (store_id) WHERE status = 'OPEN' DO NOTHING
            """,
            (store_id, target_date, cutoff_at),
        )
        open_day = cur.execute(
            """
            SELECT accounting_date
            FROM business_days
            WHERE store_id = %s AND status = 'OPEN'
            FOR UPDATE
            """,
            (store_id,),
        ).fetchone()
        assert open_day is not None
        return open_day["accounting_date"], False
