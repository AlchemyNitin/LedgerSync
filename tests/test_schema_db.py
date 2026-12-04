from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import os
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg.errors import CheckViolation, RaiseException, UniqueViolation
import pytest

from app.config import get_settings
from app.db.connection import close_pool, get_connection, init_pool, run_migrations


def _resolve_test_dsn() -> str:
    if os.getenv("TEST_DATABASE_URL"):
        return os.environ["TEST_DATABASE_URL"]
    return get_settings().database_url


@pytest.fixture(scope="module")
def db_dsn() -> str:
    dsn = _resolve_test_dsn()
    run_migrations(database_url=dsn)
    init_pool(database_url=dsn)
    yield dsn
    close_pool()


@pytest.fixture(autouse=True)
def clean_tables(db_dsn: str) -> None:
    """Reset mutable/append-only tables cleanly in a fresh schema test state?

    Note: raw_events, ledger_entries, ledger_lines, and business_days have
    append-only triggers forbidding DELETE, while TRUNCATE resets test state
    between tests without weakening row-level immutability triggers.
    """
    with psycopg.connect(db_dsn, autocommit=True) as conn:
        conn.execute(
            """
            TRUNCATE TABLE
                ledger_lines,
                ledger_entries,
                orphan_events,
                loyalty_crdt_ops,
                loyalty_accounts,
                store_card_offline_usage,
                store_gift_card_escrow,
                gift_cards,
                daily_sales_summary,
                business_days,
                raw_events
            RESTART IDENTITY CASCADE
            """
        )


def test_migrations_are_idempotent_and_detect_checksum_drift(
    db_dsn: str, tmp_path: Path
) -> None:
    assert run_migrations(database_url=db_dsn) == []

    # Verify checksum mismatch raises RuntimeError on tampered migration
    mig_file = tmp_path / "001_initial_schema.sql"
    mig_file.write_text("-- tampered migration\nSELECT 1;", encoding="utf-8")
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        run_migrations(database_url=db_dsn, migrations_dir=tmp_path)


def test_raw_events_idempotent_insert_and_immutability(db_dsn: str) -> None:
    eid = uuid4()
    now = datetime(2026, 12, 4, 15, 0, tzinfo=timezone.utc)

    with get_connection() as conn:
        with conn.transaction():
            res1 = conn.execute(
                """
                INSERT INTO raw_events (
                    event_id, event_type, store_id, terminal_id,
                    event_time, payload
                ) VALUES (%s, 'sale', 'store-1', 'term-1', %s, '{"total_minor": 100}'::jsonb)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (eid, now),
            ).fetchone()
            assert res1 is not None

            res2 = conn.execute(
                """
                INSERT INTO raw_events (
                    event_id, event_type, store_id, terminal_id,
                    event_time, payload
                ) VALUES (%s, 'sale', 'store-1', 'term-1', %s, '{"total_minor": 100}'::jsonb)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (eid, now),
            ).fetchone()
            assert res2 is None

        # Allowed transition: processing_status & accounting_date
        with conn.transaction():
            conn.execute(
                """
                UPDATE raw_events
                SET processing_status = 'PROCESSED',
                    accounting_date = %s,
                    processed_at = NOW()
                WHERE event_id = %s
                """,
                (date(2026, 12, 4), eid),
            )

        # Forbidden: mutating immutable payload
        with pytest.raises(RaiseException, match="Immutable columns"):
            with conn.transaction():
                conn.execute(
                    "UPDATE raw_events SET payload = '{}'::jsonb WHERE event_id = %s",
                    (eid,),
                )

        # Forbidden: deleting from raw_events
        with pytest.raises(RaiseException, match="DELETE is forbidden"):
            with conn.transaction():
                conn.execute("DELETE FROM raw_events WHERE event_id = %s", (eid,))


def test_double_entry_ledger_balance_and_closed_day_enforcement(db_dsn: str) -> None:
    eid_sale = uuid4()
    eid_late = uuid4()
    now = datetime(2026, 12, 4, 16, 0, tzinfo=timezone.utc)
    acct_date = date(2026, 12, 4)
    cutoff = datetime(2026, 12, 5, 2, 0, tzinfo=timezone.utc)

    with get_connection() as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO raw_events (event_id, event_type, store_id, terminal_id, event_time, payload)
                VALUES
                    (%s, 'sale', 'store-1', 'term-1', %s, '{}'::jsonb),
                    (%s, 'sale', 'store-1', 'term-1', %s, '{}'::jsonb)
                """,
                (eid_sale, now, eid_late, now),
            )
            conn.execute(
                """
                INSERT INTO business_days (store_id, accounting_date, status, cutoff_at)
                VALUES ('store-1', %s, 'OPEN', %s)
                """,
                (acct_date, cutoff),
            )

        # Unbalanced entry must fail on COMMIT via deferred constraint trigger
        with pytest.raises(RaiseException, match="unbalanced"):
            with conn.transaction():
                row = conn.execute(
                    """
                    INSERT INTO ledger_entries (event_id, store_id, accounting_date, event_type)
                    VALUES (%s, 'store-1', %s, 'sale')
                    RETURNING id
                    """,
                    (eid_sale, acct_date),
                ).fetchone()
                conn.execute(
                    """
                    INSERT INTO ledger_lines (entry_id, account_code, debit_minor, credit_minor)
                    VALUES
                        (%s, 'CASH_CLEARING', 1000, 0),
                        (%s, 'SALES_REVENUE', 0, 900)
                    """,
                    (row["id"], row["id"]),
                )

        # Balanced entry succeeds
        with conn.transaction():
            row = conn.execute(
                """
                INSERT INTO ledger_entries (event_id, store_id, accounting_date, event_type)
                VALUES (%s, 'store-1', %s, 'sale')
                RETURNING id
                """,
                (eid_sale, acct_date),
            ).fetchone()
            conn.execute(
                """
                INSERT INTO ledger_lines (entry_id, account_code, debit_minor, credit_minor)
                VALUES
                    (%s, 'CASH_CLEARING', 1080, 0),
                    (%s, 'SALES_REVENUE', 0, 1000),
                    (%s, 'TAX_PAYABLE', 0, 80)
                """,
                (row["id"], row["id"], row["id"]),
            )

        # Close business day and verify posting into closed day is rejected
        with conn.transaction():
            conn.execute(
                """
                UPDATE business_days
                SET status = 'CLOSED', closed_at = NOW()
                WHERE store_id = 'store-1' AND accounting_date = %s
                """,
                (acct_date,),
            )

        with pytest.raises(RaiseException, match="CLOSED business_day"):
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO ledger_entries (event_id, store_id, accounting_date, event_type)
                    VALUES (%s, 'store-1', %s, 'sale')
                    """,
                    (eid_late, acct_date),
                )


def test_one_open_business_day_per_store_enforced(db_dsn: str) -> None:
    with get_connection() as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO business_days (store_id, accounting_date, status, cutoff_at)
                VALUES ('store-1', '2026-12-04', 'OPEN', '2026-12-05T02:00:00Z')
                """
            )
        with pytest.raises(UniqueViolation):
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO business_days (store_id, accounting_date, status, cutoff_at)
                    VALUES ('store-1', '2026-12-05', 'OPEN', '2026-12-06T02:00:00Z')
                    """
                )


def test_gift_card_escrow_and_store_card_offline_usage(db_dsn: str) -> None:
    with get_connection() as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO gift_cards (card_id, balance_minor, offline_cap_minor)
                VALUES ('gc-100', 2000, 5000)
                """
            )
            conn.execute(
                """
                INSERT INTO store_gift_card_escrow (store_id, escrow_budget_minor, escrow_used_minor)
                VALUES ('store-1', 50000, 1500)
                """
            )
            conn.execute(
                """
                INSERT INTO store_card_offline_usage (store_id, card_id, offline_spent_minor)
                VALUES ('store-1', 'gc-100', 1500)
                """
            )

        with pytest.raises(CheckViolation):
            with conn.transaction():
                conn.execute(
                    "UPDATE gift_cards SET balance_minor = -1 WHERE card_id = 'gc-100'"
                )


def test_loyalty_crdt_and_read_model_truncate_rebuild_safety(db_dsn: str) -> None:
    eid1 = uuid4()
    eid2 = uuid4()
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

    with get_connection() as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO raw_events (event_id, event_type, store_id, terminal_id, event_time, payload)
                VALUES
                    (%s, 'loyalty_burn', 'store-1', 'term-1', %s, '{"points": 120}'::jsonb),
                    (%s, 'loyalty_earn', 'store-1', 'term-1', %s, '{"points": 100}'::jsonb)
                """,
                (eid1, now, eid2, now + timedelta(minutes=1)),
            )
            conn.execute(
                """
                INSERT INTO loyalty_crdt_ops (event_id, customer_id, op_type, points)
                VALUES
                    (%s, 'cust-1', 'BURN', 120),
                    (%s, 'cust-1', 'EARN', 100)
                """,
                (eid1, eid2),
            )
            conn.execute(
                """
                INSERT INTO loyalty_accounts (customer_id, p_total, n_total)
                VALUES ('cust-1', 100, 120)
                """
            )
            row = conn.execute(
                "SELECT net_balance, available_balance FROM loyalty_accounts WHERE customer_id = 'cust-1'"
            ).fetchone()
            assert row["net_balance"] == -20
            assert row["available_balance"] == 0

        # Verify loyalty tables and daily_sales_summary can be truncated cleanly
        # for deterministic rebuild from raw_events
        with conn.transaction():
            conn.execute(
                "TRUNCATE TABLE loyalty_crdt_ops, loyalty_accounts, daily_sales_summary"
            )
        count = conn.execute("SELECT COUNT(*) AS cnt FROM raw_events").fetchone()["cnt"]
        assert count == 2


def test_orphan_events_state_machine_and_ledger_append_only(db_dsn: str) -> None:
    sale_id = uuid4()
    ret_id = uuid4()
    now = datetime(2026, 12, 4, 14, 0, tzinfo=timezone.utc)
    acct_date = date(2026, 12, 4)

    with get_connection() as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO raw_events (event_id, event_type, store_id, terminal_id, event_time, payload)
                VALUES
                    (%s, 'return', 'store-1', 'term-1', %s, '{}'::jsonb),
                    (%s, 'sale', 'store-1', 'term-1', %s, '{}'::jsonb)
                """,
                (ret_id, now, sale_id, now),
            )

        # RESOLVED without resolved_at / resolved_by_event_id must fail CHECK
        with pytest.raises(CheckViolation):
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO orphan_events (
                        event_id, parent_event_id, event_type, store_id,
                        status, event_time, ingested_time, expires_at
                    ) VALUES (%s, %s, 'return', 'store-1', 'RESOLVED', %s, %s, %s)
                    """,
                    (ret_id, sale_id, now, now, now + timedelta(hours=48)),
                )

        # Valid PENDING_PARENT -> RESOLVED transition
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO orphan_events (
                    event_id, parent_event_id, event_type, store_id,
                    status, event_time, ingested_time, expires_at
                ) VALUES (%s, %s, 'return', 'store-1', 'PENDING_PARENT', %s, %s, %s)
                """,
                (ret_id, sale_id, now, now, now + timedelta(hours=48)),
            )
            conn.execute(
                """
                UPDATE orphan_events
                SET status = 'RESOLVED',
                    resolved_at = NOW(),
                    resolved_by_event_id = %s,
                    updated_at = NOW()
                WHERE event_id = %s
                """,
                (sale_id, ret_id),
            )

        # Ledger entry with < 2 lines must fail on COMMIT
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO business_days (store_id, accounting_date, status, cutoff_at)
                VALUES ('store-1', %s, 'OPEN', '2026-12-05T02:00:00Z')
                """,
                (acct_date,),
            )

        with pytest.raises(RaiseException, match="at least 2 lines"):
            with conn.transaction():
                row = conn.execute(
                    """
                    INSERT INTO ledger_entries (event_id, store_id, accounting_date, event_type)
                    VALUES (%s, 'store-1', %s, 'sale')
                    RETURNING id
                    """,
                    (sale_id, acct_date),
                ).fetchone()
                conn.execute(
                    """
                    INSERT INTO ledger_lines (entry_id, account_code, debit_minor, credit_minor)
                    VALUES (%s, 'CASH_CLEARING', 500, 0)
                    """,
                    (row["id"],),
                )

