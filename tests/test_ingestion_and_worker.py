from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
import json
import os
import time
from uuid import UUID, uuid4

import httpx
import psycopg
from psycopg.rows import dict_row
import pytest

from app.config import get_settings
from app.db.connection import close_pool, init_pool, run_migrations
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


@pytest.fixture(autouse=True)
def clean_tables(db_dsn: str) -> None:
    with psycopg.connect(db_dsn, autocommit=True) as conn:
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
                daily_sales_summary
            RESTART IDENTITY CASCADE
            """
        )


def _sale_event(
    *,
    event_id: UUID | None = None,
    store_id: str = "store-001",
    terminal_id: str = "term-01",
    subtotal_minor: int = 1000,
    tax_minor: int = 80,
    event_time: datetime | None = None,
) -> dict:
    return {
        "event_id": str(event_id or uuid4()),
        "event_type": "sale",
        "store_id": store_id,
        "terminal_id": terminal_id,
        "event_time": (
            event_time or datetime(2026, 12, 4, 14, 0, tzinfo=timezone.utc)
        ).isoformat(),
        "currency": "USD",
        "is_offline": False,
        "subtotal_minor": subtotal_minor,
        "tax_minor": tax_minor,
        "total_minor": subtotal_minor + tax_minor,
    }


def _return_event(
    *,
    parent_event_id: UUID,
    event_id: UUID | None = None,
    store_id: str = "store-001",
    subtotal_minor: int = 400,
    tax_minor: int = 32,
    event_time: datetime | None = None,
) -> dict:
    return {
        "event_id": str(event_id or uuid4()),
        "event_type": "return",
        "parent_event_id": str(parent_event_id),
        "store_id": store_id,
        "terminal_id": "term-01",
        "event_time": (
            event_time or datetime(2026, 12, 4, 15, 0, tzinfo=timezone.utc)
        ).isoformat(),
        "currency": "USD",
        "is_offline": False,
        "subtotal_minor": subtotal_minor,
        "tax_minor": tax_minor,
        "total_minor": subtotal_minor + tax_minor,
    }


def _void_event(
    *,
    parent_event_id: UUID,
    total_minor: int,
    event_id: UUID | None = None,
    store_id: str = "store-001",
) -> dict:
    return {
        "event_id": str(event_id or uuid4()),
        "event_type": "void",
        "parent_event_id": str(parent_event_id),
        "store_id": store_id,
        "terminal_id": "term-01",
        "event_time": datetime(2026, 12, 4, 15, 5, tzinfo=timezone.utc).isoformat(),
        "currency": "USD",
        "is_offline": False,
        "total_minor": total_minor,
        "reason": "Customer canceled",
    }


def _wait_until_settled(dsn: str, event_ids: list[str], timeout_s: float = 5.0) -> None:
    """Drain pending events deterministically whether or not external worker is running."""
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


def test_duplicate_events_same_batch_and_separate_batches(db_dsn: str) -> None:
    e1 = _sale_event()
    e2 = _sale_event()

    # Same-batch duplicate: [e1, e1, e2]
    resp1 = httpx.post(
        f"{API_1_URL}/api/v1/events/batch",
        json={"events": [e1, e1, e2]},
        timeout=10.0,
    )
    assert resp1.status_code == 200
    body1 = resp1.json()
    assert body1["accepted"] == 2
    assert body1["duplicate"] == 1
    assert body1["rejected"] == 0
    assert [r["status"] for r in body1["results"]] == [
        "accepted",
        "duplicate",
        "accepted",
    ]

    # Separate-batch duplicate sent to api-2
    resp2 = httpx.post(
        f"{API_2_URL}/api/v1/events/batch",
        json={"events": [e1, e2]},
        timeout=10.0,
    )
    assert resp2.status_code == 200
    body2 = resp2.json()
    assert body2["accepted"] == 0
    assert body2["duplicate"] == 2
    assert body2["rejected"] == 0

    with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
        cnt = conn.execute("SELECT COUNT(*) AS cnt FROM raw_events").fetchone()["cnt"]
        assert cnt == 2


def test_concurrent_identical_batches_across_two_replicas(db_dsn: str) -> None:
    batch = [_sale_event(subtotal_minor=500 + i, tax_minor=40) for i in range(100)]
    batch_reversed = list(reversed(batch))

    def _post(url: str, payload: list[dict]) -> httpx.Response:
        return httpx.post(
            f"{url}/api/v1/events/batch",
            json={"events": payload},
            timeout=15.0,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_post, API_1_URL, batch)
        f2 = pool.submit(_post, API_2_URL, batch_reversed)
        r1 = f1.result()
        r2 = f2.result()

    assert r1.status_code == 200
    assert r2.status_code == 200

    b1 = r1.json()
    b2 = r2.json()
    assert b1["rejected"] == 0
    assert b2["rejected"] == 0
    assert b1["accepted"] + b2["accepted"] == 100
    assert b1["duplicate"] + b2["duplicate"] == 100

    with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
        cnt = conn.execute("SELECT COUNT(*) AS cnt FROM raw_events").fetchone()["cnt"]
        assert cnt == 100


def test_partial_batch_validation_isolates_invalid_events(db_dsn: str) -> None:
    valid_sale = _sale_event()
    # First ingest valid_sale so it is a duplicate on the next mixed batch
    httpx.post(
        f"{API_1_URL}/api/v1/events/batch",
        json={"events": [valid_sale]},
        timeout=10.0,
    )

    new_sale = _sale_event(subtotal_minor=2000, tax_minor=160)
    bad_float = _sale_event()
    bad_float["subtotal_minor"] = 100.5  # float forbidden

    bad_total = _sale_event(subtotal_minor=500, tax_minor=40)
    bad_total["total_minor"] = 999  # mismatch

    resp = httpx.post(
        f"{API_2_URL}/api/v1/events/batch",
        json={"events": [valid_sale, bad_float, new_sale, bad_total]},
        timeout=10.0,
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["accepted"] == 1
    assert body["duplicate"] == 1
    assert body["rejected"] == 2
    assert [r["status"] for r in body["results"]] == [
        "duplicate",
        "rejected",
        "accepted",
        "rejected",
    ]
    assert body["results"][1]["error"] is not None
    assert body["results"][3]["error"] is not None
    _wait_until_settled(db_dsn, [valid_sale["event_id"], new_sale["event_id"]])


def test_out_of_order_void_before_sale_and_double_void_prevention(db_dsn: str) -> None:
    sale_id = uuid4()
    void1 = _void_event(parent_event_id=sale_id, total_minor=1080)
    void2 = _void_event(parent_event_id=sale_id, total_minor=1080)
    sale = _sale_event(event_id=sale_id, subtotal_minor=1000, tax_minor=80)

    # Ingest void1 BEFORE sale arrives
    r_void = httpx.post(
        f"{API_1_URL}/api/v1/events/batch",
        json={"events": [void1]},
        timeout=10.0,
    )
    assert r_void.status_code == 200
    _wait_until_settled(db_dsn, [void1["event_id"]])

    # Verify void1 is parked as PARKED_ORPHAN / PENDING_PARENT
    ev_detail = httpx.get(f"{API_2_URL}/api/v1/events/{void1['event_id']}", timeout=10.0)
    assert ev_detail.status_code == 200
    detail_json = ev_detail.json()
    assert detail_json["processing_status"] == "PARKED_ORPHAN"
    assert detail_json["orphan_state"]["status"] == "PENDING_PARENT"
    assert detail_json["ledger_entry"] is None

    # Now ingest parent sale + duplicate void2
    r_sale = httpx.post(
        f"{API_2_URL}/api/v1/events/batch",
        json={"events": [sale, void2]},
        timeout=10.0,
    )
    assert r_sale.status_code == 200
    _wait_until_settled(db_dsn, [sale["event_id"], void2["event_id"]])

    # Verify void1 resolved and sale processed
    v1_after = httpx.get(f"{API_1_URL}/api/v1/events/{void1['event_id']}", timeout=10.0).json()
    assert v1_after["processing_status"] == "PROCESSED"
    assert v1_after["orphan_state"]["status"] == "RESOLVED"
    assert v1_after["ledger_entry"] is not None

    # Verify void2 failed cleanly (double-void prevented)
    v2_after = httpx.get(f"{API_1_URL}/api/v1/events/{void2['event_id']}", timeout=10.0).json()
    assert v2_after["processing_status"] == "FAILED"
    assert "already voided" in v2_after["error_reason"]
    assert v2_after["ledger_entry"] is None

    # Daily report nets to 0 after sale + void1
    report = httpx.get(
        f"{API_1_URL}/api/v1/reports/daily/store-001/2026-12-04", timeout=10.0
    )
    assert report.status_code == 200
    rep = report.json()
    assert rep["gross_sales_minor"] == 1000
    assert rep["voids_minor"] == 1000
    assert rep["net_sales_minor"] == 0
    assert rep["tax_minor"] == 0
    assert rep["event_count"] == 2

    # Verify all ledger entries are strictly balanced
    with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
        unbalanced = conn.execute(
            """
            SELECT entry_id
            FROM ledger_lines
            GROUP BY entry_id
            HAVING SUM(debit_minor) <> SUM(credit_minor)
            """
        ).fetchall()
        assert unbalanced == []


def test_out_of_order_return_before_sale_and_over_return_prevention(db_dsn: str) -> None:
    sale_id = uuid4()
    ret1 = _return_event(
        parent_event_id=sale_id,
        subtotal_minor=600,
        tax_minor=48,
        event_time=datetime(2026, 12, 4, 15, 0, tzinfo=timezone.utc),
    )
    ret2 = _return_event(
        parent_event_id=sale_id,
        subtotal_minor=500,
        tax_minor=40,
        event_time=datetime(2026, 12, 4, 15, 5, tzinfo=timezone.utc),
    )
    sale = _sale_event(event_id=sale_id, subtotal_minor=1000, tax_minor=80)

    # Park both returns before sale arrives
    httpx.post(
        f"{API_1_URL}/api/v1/events/batch",
        json={"events": [ret1, ret2]},
        timeout=10.0,
    )
    _wait_until_settled(db_dsn, [ret1["event_id"], ret2["event_id"]])

    # Now ingest sale; ret1 resolves (600 <= 1000), ret2 exceeds remaining and becomes REJECTED
    httpx.post(
        f"{API_2_URL}/api/v1/events/batch",
        json={"events": [sale]},
        timeout=10.0,
    )
    _wait_until_settled(db_dsn, [sale["event_id"]])

    r1_detail = httpx.get(f"{API_1_URL}/api/v1/events/{ret1['event_id']}", timeout=10.0).json()
    assert r1_detail["processing_status"] == "PROCESSED"
    assert r1_detail["orphan_state"]["status"] == "RESOLVED"

    r2_detail = httpx.get(f"{API_1_URL}/api/v1/events/{ret2['event_id']}", timeout=10.0).json()
    assert r2_detail["processing_status"] == "FAILED"
    assert r2_detail["orphan_state"]["status"] == "REJECTED"
    assert "exceed" in r2_detail["error_reason"]

    rep = httpx.get(
        f"{API_2_URL}/api/v1/reports/daily/store-001/2026-12-04", timeout=10.0
    ).json()
    assert rep["gross_sales_minor"] == 1000
    assert rep["returns_minor"] == 600
    assert rep["net_sales_minor"] == 400
    assert rep["tax_minor"] == 32


def test_process_pending_batch_deterministic_direct_call(db_dsn: str) -> None:
    """Invoke process_pending_batch(conn=conn) directly without sleep loops."""
    sale_id = uuid4()
    sale = _sale_event(event_id=sale_id, subtotal_minor=1500, tax_minor=120)
    ret = _return_event(parent_event_id=sale_id, subtotal_minor=500, tax_minor=40)

    with psycopg.connect(db_dsn, autocommit=False, row_factory=dict_row) as conn:
        # Uncommitted inserts on this connection are isolated from the background worker
        for ev in (ret, sale):  # intentionally out of order in the same batch!
            conn.execute(
                """
                INSERT INTO raw_events (
                    event_id, event_type, store_id, terminal_id, parent_event_id,
                    currency, is_offline, event_time, payload
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                """,
                (
                    UUID(ev["event_id"]),
                    ev["event_type"],
                    ev["store_id"],
                    ev["terminal_id"],
                    UUID(ev["parent_event_id"]) if "parent_event_id" in ev else None,
                    ev["currency"],
                    ev["is_offline"],
                    datetime.fromisoformat(ev["event_time"]),
                    json.dumps(ev),
                ),
            )

        processed = process_pending_batch(conn=conn, batch_size=10)
        assert processed == 2

        statuses = conn.execute(
            "SELECT event_type, processing_status FROM raw_events ORDER BY id"
        ).fetchall()
        assert [(s["event_type"], s["processing_status"]) for s in statuses] == [
            ("return", "PROCESSED"),
            ("sale", "PROCESSED"),
        ]
        conn.rollback()
