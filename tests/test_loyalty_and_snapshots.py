from __future__ import annotations

from datetime import datetime, timezone
import os
import random
import time
from uuid import UUID, uuid4

import httpx
from hypothesis import given, settings as hyp_settings, strategies as st
import psycopg
from psycopg.rows import dict_row
import pytest

from app.config import get_settings
from app.db.connection import close_pool, init_pool, run_migrations
from app.domain.loyalty import process_loyalty_event
from app.domain.rebuild import compute_daily_summary_hash, compute_loyalty_hash
from app.worker.processor import process_pending_batch

API_1_URL = os.getenv("API_1_URL", "http://api-1:8000")
API_2_URL = os.getenv("API_2_URL", "http://api-2:8000")


def _resolve_dsn() -> str:
    return os.getenv("TEST_DATABASE_URL") or get_settings().database_url


@pytest.fixture(scope="module")
def db_dsn() -> str:
    dsn = _resolve_dsn()
    run_migrations(database_url=dsn)
    init_pool(database_url=dsn)
    yield dsn
    close_pool()


def _truncate_all(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            """
            TRUNCATE TABLE
                raw_events,
                orphan_events,
                business_days,
                ledger_entries,
                ledger_lines,
                loyalty_crdt_ops,
                loyalty_accounts,
                store_card_offline_usage,
                store_gift_card_escrow,
                gift_cards,
                daily_sales_summary,
                read_model_snapshots
            RESTART IDENTITY CASCADE
            """
        )


@pytest.fixture(autouse=True)
def clean_tables(db_dsn: str) -> None:
    _truncate_all(db_dsn)


def _loyalty_event(
    *,
    event_id: UUID | None = None,
    event_type: str,
    customer_id: str,
    points: int,
    store_id: str = "store-001",
    is_offline: bool = True,
    event_time: datetime | None = None,
) -> dict:
    return {
        "event_id": str(event_id or uuid4()),
        "event_type": event_type,
        "store_id": store_id,
        "terminal_id": "term-01",
        "event_time": (
            event_time or datetime(2026, 12, 4, 15, 0, tzinfo=timezone.utc)
        ).isoformat(),
        "currency": "USD",
        "is_offline": is_offline,
        "customer_id": customer_id,
        "points": points,
    }


def _wait_until_settled(dsn: str, event_ids: list[str], timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    uuids = [UUID(eid) for eid in event_ids]
    while time.monotonic() < deadline:
        process_pending_batch()
        with psycopg.connect(dsn, row_factory=dict_row) as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM raw_events
                WHERE event_id = ANY(%s)
                  AND processing_status = 'PENDING'
                """,
                (uuids,),
            ).fetchone()
            if row is not None and row["cnt"] == 0:
                return
        time.sleep(0.05)
    raise TimeoutError(f"Events remained PENDING after {timeout_s}s: {event_ids}")


@hyp_settings(max_examples=20, deadline=None)
@given(
    ops=st.lists(
        st.tuples(
            st.sampled_from(["cust-A", "cust-B", "cust-C"]),
            st.sampled_from(["loyalty_earn", "loyalty_burn"]),
            st.integers(min_value=1, max_value=5000),
            st.sampled_from(["store-001", "store-002", "store-003"]),
        ),
        min_size=1,
        max_size=20,
    ),
    seed=st.integers(min_value=0, max_value=10_000),
)
def test_hypothesis_loyalty_crdt_commutativity_and_idempotency(
    db_dsn: str,
    ops: list[tuple[str, str, int, str]],
    seed: int,
) -> None:
    events = [
        _loyalty_event(
            event_type=op_type,
            customer_id=cust_id,
            points=pts,
            store_id=store_id,
            is_offline=True,
        )
        for cust_id, op_type, pts, store_id in ops
    ]

    # Run 1: original order
    _truncate_all(db_dsn)
    httpx.post(f"{API_1_URL}/api/v1/events/batch", json={"events": events}, timeout=10.0)
    _wait_until_settled(db_dsn, [e["event_id"] for e in events])

    with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
        hash_run1 = compute_loyalty_hash(conn)
        state_run1 = conn.execute(
            """
            SELECT customer_id, p_total, n_total, net_balance, available_balance
            FROM loyalty_accounts
            ORDER BY customer_id
            """
        ).fetchall()

    # Run 2: randomly permuted arrival order + duplicate deliveries
    rng = random.Random(seed)
    permuted = list(events)
    rng.shuffle(permuted)
    duplicated_stream = permuted + rng.sample(permuted, k=max(1, len(permuted) // 2))
    rng.shuffle(duplicated_stream)

    _truncate_all(db_dsn)
    httpx.post(
        f"{API_2_URL}/api/v1/events/batch",
        json={"events": duplicated_stream},
        timeout=10.0,
    )
    _wait_until_settled(db_dsn, [e["event_id"] for e in events])

    # Also replay one event directly through process_loyalty_event to verify op-level idempotency
    with psycopg.connect(db_dsn, autocommit=False, row_factory=dict_row) as conn:
        sample = conn.execute(
            "SELECT * FROM raw_events WHERE processing_status = 'PROCESSED' LIMIT 1"
        ).fetchone()
        assert sample is not None
        with conn.transaction():
            process_loyalty_event(
                conn,
                sample,
                sample["accounting_date"],
                sample["is_late_adjustment"],
            )
        conn.commit()
        hash_run2 = compute_loyalty_hash(conn)
        state_run2 = conn.execute(
            """
            SELECT customer_id, p_total, n_total, net_balance, available_balance
            FROM loyalty_accounts
            ORDER BY customer_id
            """
        ).fetchall()

    assert hash_run1 == hash_run2
    assert state_run1 == state_run2


def test_out_of_order_burn_before_earn_and_late_loyalty_tagging(db_dsn: str) -> None:
    t_day1 = datetime(2026, 12, 4, 16, 0, tzinfo=timezone.utc)
    burn = _loyalty_event(
        event_type="loyalty_burn",
        customer_id="cust-oob",
        points=150,
        store_id="store-001",
        is_offline=True,
        event_time=t_day1,
    )
    httpx.post(f"{API_1_URL}/api/v1/events/batch", json={"events": [burn]}, timeout=10.0)
    _wait_until_settled(db_dsn, [burn["event_id"]])

    acct_after_burn = httpx.get(
        f"{API_1_URL}/api/v1/loyalty/cust-oob", timeout=10.0
    ).json()
    assert acct_after_burn["p_total"] == 0
    assert acct_after_burn["n_total"] == 150
    assert acct_after_burn["net_balance"] == -150
    assert acct_after_burn["available_balance"] == 0
    assert acct_after_burn["op_count"] == 1

    earn1 = _loyalty_event(
        event_type="loyalty_earn",
        customer_id="cust-oob",
        points=100,
        store_id="store-002",
        is_offline=True,
        event_time=t_day1,
    )
    earn2 = _loyalty_event(
        event_type="loyalty_earn",
        customer_id="cust-oob",
        points=80,
        store_id="store-002",
        is_offline=False,
        event_time=t_day1,
    )
    httpx.post(
        f"{API_2_URL}/api/v1/events/batch",
        json={"events": [earn1, earn2]},
        timeout=10.0,
    )
    _wait_until_settled(db_dsn, [earn1["event_id"], earn2["event_id"]])

    acct_after_earns = httpx.get(
        f"{API_2_URL}/api/v1/loyalty/cust-oob", timeout=10.0
    ).json()
    assert acct_after_earns["p_total"] == 180
    assert acct_after_earns["n_total"] == 150
    assert acct_after_earns["net_balance"] == 30
    assert acct_after_earns["available_balance"] == 30
    assert acct_after_earns["op_count"] == 3

    # Close store-001 Day 1 and ingest a late loyalty event
    httpx.post(
        f"{API_1_URL}/api/v1/stores/store-001/business-days/2026-12-04/close",
        timeout=10.0,
    )
    late_earn = _loyalty_event(
        event_type="loyalty_earn",
        customer_id="cust-oob",
        points=50,
        store_id="store-001",
        is_offline=True,
        event_time=t_day1,
    )
    httpx.post(f"{API_1_URL}/api/v1/events/batch", json={"events": [late_earn]}, timeout=10.0)
    _wait_until_settled(db_dsn, [late_earn["event_id"]])

    late_detail = httpx.get(
        f"{API_1_URL}/api/v1/events/{late_earn['event_id']}", timeout=10.0
    ).json()
    assert late_detail["processing_status"] == "PROCESSED"
    assert late_detail["accounting_date"] == "2026-12-05"
    assert late_detail["is_late_adjustment"] is True
    assert late_detail["ledger_entry"] is None

    # Loyalty events do not create daily_sales_summary rows
    rep_day2 = httpx.get(
        f"{API_1_URL}/api/v1/reports/daily/store-001/2026-12-05", timeout=10.0
    )
    assert rep_day2.status_code == 404


def test_snapshot_accelerated_rebuild_matches_full_rebuild_with_orphan_gap(
    db_dsn: str,
) -> None:
    t_day1 = datetime(2026, 12, 4, 14, 0, tzinfo=timezone.utc)
    httpx.post(
        f"{API_1_URL}/api/v1/gift-cards",
        json={"card_id": "gc-snap", "amount_minor": 400, "offline_cap_minor": 1000},
        timeout=10.0,
    )

    sale1 = {
        "event_id": str(uuid4()),
        "event_type": "sale",
        "store_id": "store-001",
        "terminal_id": "term-01",
        "event_time": t_day1.isoformat(),
        "currency": "USD",
        "is_offline": False,
        "subtotal_minor": 1200,
        "tax_minor": 96,
        "total_minor": 1296,
    }
    gc1 = {
        "event_id": str(uuid4()),
        "event_type": "giftcard_redeem",
        "store_id": "store-001",
        "terminal_id": "term-01",
        "event_time": t_day1.isoformat(),
        "currency": "USD",
        "is_offline": True,
        "card_id": "gc-snap",
        "amount_minor": 700,
    }
    earn1 = _loyalty_event(
        event_type="loyalty_earn", customer_id="cust-snap", points=200, event_time=t_day1
    )

    httpx.post(
        f"{API_1_URL}/api/v1/events/batch",
        json={"events": [sale1, gc1, earn1]},
        timeout=10.0,
    )
    _wait_until_settled(db_dsn, [sale1["event_id"], gc1["event_id"], earn1["event_id"]])

    # Park an orphan return BEFORE a newer processed sale to create an in-flight ID gap
    delayed_parent_id = uuid4()
    parked_ret = {
        "event_id": str(uuid4()),
        "event_type": "return",
        "parent_event_id": str(delayed_parent_id),
        "store_id": "store-001",
        "terminal_id": "term-01",
        "event_time": t_day1.isoformat(),
        "currency": "USD",
        "is_offline": False,
        "subtotal_minor": 300,
        "tax_minor": 24,
        "total_minor": 324,
    }
    httpx.post(f"{API_1_URL}/api/v1/events/batch", json={"events": [parked_ret]}, timeout=10.0)
    _wait_until_settled(db_dsn, [parked_ret["event_id"]])

    sale_after_orphan = {
        "event_id": str(uuid4()),
        "event_type": "sale",
        "store_id": "store-001",
        "terminal_id": "term-01",
        "event_time": t_day1.isoformat(),
        "currency": "USD",
        "is_offline": False,
        "subtotal_minor": 500,
        "tax_minor": 40,
        "total_minor": 540,
    }
    httpx.post(
        f"{API_2_URL}/api/v1/events/batch",
        json={"events": [sale_after_orphan]},
        timeout=10.0,
    )
    _wait_until_settled(db_dsn, [sale_after_orphan["event_id"]])

    # Snapshot cutoff MUST stop strictly before parked_ret's id!
    snap_resp = httpx.post(f"{API_1_URL}/api/v1/admin/snapshots", timeout=10.0)
    assert snap_resp.status_code == 200
    snap = snap_resp.json()
    with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
        parked_id_row = conn.execute(
            "SELECT id FROM raw_events WHERE event_id = %s",
            (UUID(parked_ret["event_id"]),),
        ).fetchone()
        assert snap["last_raw_event_id"] < parked_id_row["id"]

    # Close Day 1, then send delayed parent sale (resolving parked_ret onto Day 2) + loyalty burn
    httpx.post(
        f"{API_1_URL}/api/v1/stores/store-001/business-days/2026-12-04/close",
        timeout=10.0,
    )
    delayed_parent_sale = {
        "event_id": str(delayed_parent_id),
        "event_type": "sale",
        "store_id": "store-001",
        "terminal_id": "term-01",
        "event_time": t_day1.isoformat(),
        "currency": "USD",
        "is_offline": False,
        "subtotal_minor": 1000,
        "tax_minor": 80,
        "total_minor": 1080,
    }
    burn1 = _loyalty_event(
        event_type="loyalty_burn", customer_id="cust-snap", points=75, event_time=t_day1
    )
    httpx.post(
        f"{API_2_URL}/api/v1/events/batch",
        json={"events": [delayed_parent_sale, burn1]},
        timeout=10.0,
    )
    _wait_until_settled(db_dsn, [delayed_parent_sale["event_id"], burn1["event_id"]])

    # Snapshot-accelerated rebuild
    snap_rebuild = httpx.post(
        f"{API_1_URL}/api/v1/admin/rebuild-read-models?use_snapshot=true",
        timeout=10.0,
    ).json()
    assert snap_rebuild["matched"] is True
    assert snap_rebuild["used_snapshot_id"] == snap["snapshot_id"]
    assert snap_rebuild["snapshot_last_raw_event_id"] == snap["last_raw_event_id"]
    assert snap_rebuild["replayed_events_count"] == 4  # sale_after_orphan, delayed_parent_sale, parked_ret, burn1

    # Full rebuild from scratch
    full_rebuild = httpx.post(
        f"{API_2_URL}/api/v1/admin/rebuild-read-models?use_snapshot=false",
        timeout=10.0,
    ).json()
    assert full_rebuild["matched"] is True
    assert full_rebuild["used_snapshot_id"] is None
    assert full_rebuild["replayed_events_count"] == 7
    assert snap_rebuild["after_daily_summary_hash"] == full_rebuild["after_daily_summary_hash"]
    assert snap_rebuild["after_loyalty_hash"] == full_rebuild["after_loyalty_hash"]

    with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
        assert compute_daily_summary_hash(conn) == full_rebuild["after_daily_summary_hash"]
        assert compute_loyalty_hash(conn) == full_rebuild["after_loyalty_hash"]
