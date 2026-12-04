from __future__ import annotations

from collections.abc import Callable
import logging
import signal
import time
from typing import Any

import psycopg
from psycopg.rows import dict_row

from app.config import get_settings
from app.db.connection import close_pool, get_connection, init_pool, run_migrations
from app.domain.business_day import resolve_open_business_day
from app.domain.gift_cards import process_giftcard_redeem
from app.domain.ledger import (
    DomainValidationError,
    mark_event_failed,
    process_return_or_void,
    process_sale,
)
from app.domain.loyalty import process_loyalty_event
from app.domain.orphans import (
    acquire_parent_sale_lock,
    expire_stale_orphans,
    get_processed_parent_sale,
    park_orphan,
    resolve_orphans_for_sale,
)

logger = logging.getLogger(__name__)

EventHandler = Callable[[psycopg.Connection, dict[str, Any]], None]


def _handle_sale(conn: psycopg.Connection, event_row: dict[str, Any]) -> None:
    acquire_parent_sale_lock(conn, event_row["event_id"])
    acct_date, is_late = resolve_open_business_day(
        conn,
        event_row["store_id"],
        event_row["event_time"],
        event_row["ingested_time"],
    )
    process_sale(conn, event_row, acct_date, is_late)
    resolve_orphans_for_sale(conn, event_row)


def _handle_return_or_void(conn: psycopg.Connection, event_row: dict[str, Any]) -> None:
    parent_id = event_row["parent_event_id"]
    if parent_id is None:
        raise DomainValidationError(
            f"{event_row['event_type']} event {event_row['event_id']} missing parent_event_id"
        )

    acquire_parent_sale_lock(conn, parent_id)
    parent_sale = get_processed_parent_sale(conn, parent_id)
    if parent_sale is None:
        settings = get_settings()
        park_orphan(conn, event_row, expiry_hours=settings.orphan_expiry_hours)
        return

    acct_date, is_late = resolve_open_business_day(
        conn,
        event_row["store_id"],
        event_row["event_time"],
        event_row["ingested_time"],
    )
    process_return_or_void(conn, event_row, parent_sale, acct_date, is_late)


def _handle_giftcard_redeem(conn: psycopg.Connection, event_row: dict[str, Any]) -> None:
    acct_date, is_late = resolve_open_business_day(
        conn,
        event_row["store_id"],
        event_row["event_time"],
        event_row["ingested_time"],
    )
    process_giftcard_redeem(conn, event_row, acct_date, is_late)


def _handle_loyalty_event(conn: psycopg.Connection, event_row: dict[str, Any]) -> None:
    acct_date, is_late = resolve_open_business_day(
        conn,
        event_row["store_id"],
        event_row["event_time"],
        event_row["ingested_time"],
    )
    process_loyalty_event(conn, event_row, acct_date, is_late)


_EVENT_HANDLERS: dict[str, EventHandler] = {
    "sale": _handle_sale,
    "return": _handle_return_or_void,
    "void": _handle_return_or_void,
    "giftcard_redeem": _handle_giftcard_redeem,
    "loyalty_earn": _handle_loyalty_event,
    "loyalty_burn": _handle_loyalty_event,
}


def process_single_event(conn: psycopg.Connection, event_row: dict[str, Any]) -> None:
    """Dispatch a single claimed raw_events row to its domain handler."""
    handler = _EVENT_HANDLERS.get(event_row["event_type"])
    if handler is None:
        raise DomainValidationError(f"Unknown event_type: {event_row['event_type']}")
    handler(conn, event_row)


def _claim_and_process_batch(conn: psycopg.Connection, limit: int) -> int:
    with conn.transaction():
        with conn.cursor(row_factory=dict_row) as cur:
            claimed = cur.execute(
                """
                SELECT id, event_id, event_type, store_id, terminal_id,
                       parent_event_id, currency, is_offline, event_time,
                       ingested_time, payload
                FROM raw_events
                WHERE processing_status = 'PENDING'
                ORDER BY ingested_time, id
                FOR UPDATE SKIP LOCKED
                LIMIT %s
                """,
                (limit,),
            ).fetchall()

        for row in claimed:
            try:
                with conn.transaction():
                    process_single_event(conn, row)
            except (DomainValidationError, KeyError, TypeError, ValueError) as exc:
                mark_event_failed(
                    conn,
                    event_id=row["event_id"],
                    error_reason=str(exc),
                )

    return len(claimed)


def process_pending_batch(
    conn: psycopg.Connection | None = None,
    batch_size: int | None = None,
) -> int:
    """Claim and process up to `batch_size` PENDING events in a single atomic pass."""
    settings = get_settings()
    limit = batch_size or settings.worker_batch_size

    if conn is not None:
        return _claim_and_process_batch(conn, limit)

    with get_connection() as pooled_conn:
        return _claim_and_process_batch(pooled_conn, limit)


def run_worker_loop() -> None:
    """Continuously poll and process pending raw_events until SIGINT/SIGTERM."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [worker] %(levelname)s %(message)s",
    )
    settings = get_settings()
    run_migrations()
    init_pool()

    stopping = False

    def _stop_handler(signum: int, frame: Any) -> None:
        nonlocal stopping
        logger.info("Received signal %s; shutting down worker...", signum)
        stopping = True

    signal.signal(signal.SIGINT, _stop_handler)
    signal.signal(signal.SIGTERM, _stop_handler)

    poll_seconds = settings.worker_poll_interval_ms / 1000.0
    logger.info(
        "Worker started (batch_size=%s, poll_interval_ms=%s)",
        settings.worker_batch_size,
        settings.worker_poll_interval_ms,
    )

    try:
        idle_ticks = 0
        while not stopping:
            processed = process_pending_batch()
            if processed < settings.worker_batch_size:
                idle_ticks += 1
                if idle_ticks >= 25:
                    idle_ticks = 0
                    with get_connection() as conn:
                        with conn.transaction():
                            expire_stale_orphans(conn)
                time.sleep(poll_seconds)
            else:
                idle_ticks = 0
    finally:
        close_pool()
        logger.info("Worker stopped.")


if __name__ == "__main__":
    run_worker_loop()
