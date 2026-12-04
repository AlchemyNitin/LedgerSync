from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import os
import time
from uuid import UUID, uuid4

import httpx
import psycopg
from psycopg.rows import dict_row
import pytest

from app.config import get_settings
from app.db.connection import close_pool, init_pool, run_migrations
from app.domain.orphans import expire_stale_orphans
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
    subtotal_minor: int = 1000,
    tax_minor: int = 80,
    event_time: datetime,
) -> dict:
    return {
        "event_id": str(event_id or uuid4()),
        "event_type": "sale",
        "store_id": store_id,
        "terminal_id": "term-01",
        "event_time": event_time.isoformat(),
        "currency": "USD",
        "is_offline": False,
        "subtotal_minor": subtotal_minor,
        "tax_minor": tax_minor,
        "total_minor": subtotal_minor + tax_minor,
    }


def _return_event(
    *,
    parent_event_id: UUID,
    store_id: str = "store-001",
    subtotal_minor: int = 200,
    tax_minor: int = 16,
    event_time: datetime,
) -> dict:
    return {
        "event_id": str(uuid4()),
        "event_type": "return",
        "parent_event_id": str(parent_event_id),
        "store_id": store_id,
        "terminal_id": "term-01",
        "event_time": event_time.isoformat(),
        "currency": "USD",
        "is_offline": False,
        "subtotal_minor": subtotal_minor,
        "tax_minor": tax_minor,
        "total_minor": subtotal_minor + tax_minor,
    }


def _giftcard_redeem_event(
    *,
    card_id: str,
    amount_minor: int,
    store_id: str = "store-001",
    is_offline: bool = False,
    event_time: datetime | None = None,
) -> dict:
    return {
        "event_id": str(uuid4()),
        "event_type": "giftcard_redeem",
        "store_id": store_id,
        "terminal_id": "term-01",
        "event_time": (
            event_time or datetime(2026, 12, 4, 16, 0, tzinfo=timezone.utc)
        ).isoformat(),
        "currency": "USD",
        "is_offline": is_offline,
        "card_id": card_id,
        "amount_minor": amount_minor,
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


def test_business_day_close_and_late_adjustments(db_dsn: str) -> None:
    day1_time = datetime(2026, 12, 4, 18, 0, tzinfo=timezone.utc)
    sale1 = _sale_event(subtotal_minor=2000, tax_minor=160, event_time=day1_time)

    httpx.post(f"{API_1_URL}/api/v1/events/batch", json={"events": [sale1]}, timeout=10.0)
    _wait_until_settled(db_dsn, [sale1["event_id"]])

    # Close 2026-12-04 explicitly
    close_resp = httpx.post(
        f"{API_1_URL}/api/v1/stores/store-001/business-days/2026-12-04/close",
        timeout=10.0,
    )
    assert close_resp.status_code == 200
    close_data = close_resp.json()
    assert close_data["status"] == "CLOSED"
    assert close_data["next_accounting_date"] == "2026-12-05"
    assert len(close_data["closed_snapshot_hash"]) == 64
    assert close_data["already_closed"] is False

    # Idempotent repeat close returns same snapshot hash
    close_again = httpx.post(
        f"{API_2_URL}/api/v1/stores/store-001/business-days/2026-12-04/close",
        timeout=10.0,
    ).json()
    assert close_again["already_closed"] is True
    assert close_again["closed_snapshot_hash"] == close_data["closed_snapshot_hash"]

    day1_report_before = httpx.get(
        f"{API_1_URL}/api/v1/reports/daily/store-001/2026-12-04", timeout=10.0
    ).json()

    # Ingest delayed sale & return whose event_time belongs to closed 2026-12-04
    late_sale_id = uuid4()
    late_sale = _sale_event(
        event_id=late_sale_id,
        subtotal_minor=1000,
        tax_minor=80,
        event_time=datetime(2026, 12, 5, 1, 30, tzinfo=timezone.utc),  # before 02:00 cutoff -> 2026-12-04!
    )
    late_ret = _return_event(
        parent_event_id=late_sale_id,
        subtotal_minor=200,
        tax_minor=16,
        event_time=datetime(2026, 12, 5, 1, 45, tzinfo=timezone.utc),
    )

    httpx.post(
        f"{API_2_URL}/api/v1/events/batch",
        json={"events": [late_sale, late_ret]},
        timeout=10.0,
    )
    _wait_until_settled(db_dsn, [late_sale["event_id"], late_ret["event_id"]])

    # Closed day 2026-12-04 must be completely untouched
    day1_report_after = httpx.get(
        f"{API_1_URL}/api/v1/reports/daily/store-001/2026-12-04", timeout=10.0
    ).json()
    assert day1_report_after == day1_report_before

    # Open day 2026-12-05 books both as late adjustments
    day2_report = httpx.get(
        f"{API_1_URL}/api/v1/reports/daily/store-001/2026-12-05", timeout=10.0
    ).json()
    assert day2_report["gross_sales_minor"] == 1000
    assert day2_report["returns_minor"] == 200
    assert day2_report["net_sales_minor"] == 800
    assert day2_report["late_adjustments_net_minor"] == 1080 - 216

    late_detail = httpx.get(
        f"{API_1_URL}/api/v1/events/{late_sale['event_id']}", timeout=10.0
    ).json()
    assert late_detail["accounting_date"] == "2026-12-05"
    assert late_detail["is_late_adjustment"] is True
    assert late_detail["ledger_entry"]["is_adjustment"] is True


def test_auto_0200_rollover_orphan_resolution_after_close_and_48h_expiry(db_dsn: str) -> None:
    sale_id = uuid4()
    day1_time = datetime(2026, 12, 4, 20, 0, tzinfo=timezone.utc)
    parked_ret = _return_event(
        parent_event_id=sale_id,
        subtotal_minor=500,
        tax_minor=40,
        event_time=day1_time,
    )
    day2_sale = _sale_event(
        subtotal_minor=3000,
        tax_minor=240,
        event_time=datetime(2026, 12, 5, 2, 15, tzinfo=timezone.utc),  # >= 02:00Z -> triggers rollover
    )
    late_parent_sale = _sale_event(
        event_id=sale_id,
        subtotal_minor=1000,
        tax_minor=80,
        event_time=day1_time,
    )

    # 1. Park orphan return on Day 1
    httpx.post(f"{API_1_URL}/api/v1/events/batch", json={"events": [parked_ret]}, timeout=10.0)
    _wait_until_settled(db_dsn, [parked_ret["event_id"]])

    # 2. Day 2 event arrives past 02:00Z -> auto-closes Day 1 and opens Day 2
    httpx.post(f"{API_2_URL}/api/v1/events/batch", json={"events": [day2_sale]}, timeout=10.0)
    _wait_until_settled(db_dsn, [day2_sale["event_id"]])

    # 3. Late parent sale arrives -> resolves parked orphan onto OPEN Day 2 (NOT closed Day 1!)
    httpx.post(f"{API_1_URL}/api/v1/events/batch", json={"events": [late_parent_sale]}, timeout=10.0)
    _wait_until_settled(db_dsn, [late_parent_sale["event_id"]])

    ret_detail = httpx.get(
        f"{API_1_URL}/api/v1/events/{parked_ret['event_id']}", timeout=10.0
    ).json()
    assert ret_detail["processing_status"] == "PROCESSED"
    assert ret_detail["accounting_date"] == "2026-12-05"
    assert ret_detail["is_late_adjustment"] is True
    assert ret_detail["orphan_state"]["status"] == "RESOLVED"

    # 4. Verify 48-hour orphan expiry sweep
    unmatched_ret = _return_event(parent_event_id=uuid4(), event_time=day1_time)
    httpx.post(f"{API_1_URL}/api/v1/events/batch", json={"events": [unmatched_ret]}, timeout=10.0)
    _wait_until_settled(db_dsn, [unmatched_ret["event_id"]])

    with psycopg.connect(db_dsn, autocommit=False, row_factory=dict_row) as conn:
        with conn.transaction():
            expired = expire_stale_orphans(
                conn,
                as_of=datetime.now(timezone.utc) + timedelta(hours=49),
            )
            assert expired == 1

    exp_detail = httpx.get(
        f"{API_1_URL}/api/v1/events/{unmatched_ret['event_id']}", timeout=10.0
    ).json()
    assert exp_detail["processing_status"] == "EXPIRED_FOR_REVIEW"
    assert exp_detail["orphan_state"]["status"] == "EXPIRED_FOR_REVIEW"


def test_concurrent_online_giftcard_redeem_across_replicas(db_dsn: str) -> None:
    issue = httpx.post(
        f"{API_1_URL}/api/v1/gift-cards",
        json={"card_id": "gc-online-1", "amount_minor": 1000, "offline_cap_minor": 500},
        timeout=10.0,
    )
    assert issue.status_code == 200
    assert issue.json()["balance_minor"] == 1000

    e1 = _giftcard_redeem_event(card_id="gc-online-1", amount_minor=600, is_offline=False)
    e2 = _giftcard_redeem_event(card_id="gc-online-1", amount_minor=600, is_offline=False)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(
            httpx.post,
            f"{API_1_URL}/api/v1/events/batch",
            json={"events": [e1]},
            timeout=10.0,
        )
        f2 = pool.submit(
            httpx.post,
            f"{API_2_URL}/api/v1/events/batch",
            json={"events": [e2]},
            timeout=10.0,
        )
        assert f1.result().status_code == 200
        assert f2.result().status_code == 200

    _wait_until_settled(db_dsn, [e1["event_id"], e2["event_id"]])

    d1 = httpx.get(f"{API_1_URL}/api/v1/events/{e1['event_id']}", timeout=10.0).json()
    d2 = httpx.get(f"{API_2_URL}/api/v1/events/{e2['event_id']}", timeout=10.0).json()
    statuses = sorted([d1["processing_status"], d2["processing_status"]])
    assert statuses == ["FAILED", "PROCESSED"]

    card = httpx.get(f"{API_1_URL}/api/v1/gift-cards/gc-online-1", timeout=10.0).json()
    assert card["balance_minor"] == 400
    assert card["overspend_total_minor"] == 0
    assert card["status"] == "ACTIVE"


def test_multi_store_offline_giftcard_escrow_and_overspend_loss(db_dsn: str) -> None:
    httpx.post(
        f"{API_1_URL}/api/v1/gift-cards",
        json={"card_id": "gc-off-1", "amount_minor": 1000, "offline_cap_minor": 800},
        timeout=10.0,
    )
    httpx.post(
        f"{API_1_URL}/api/v1/gift-cards",
        json={"card_id": "gc-off-2", "amount_minor": 2000, "offline_cap_minor": 1000},
        timeout=10.0,
    )
    assert (
        httpx.put(
            f"{API_1_URL}/api/v1/stores/store-A/escrow",
            json={"escrow_budget_minor": 1500},
            timeout=10.0,
        ).status_code
        == 200
    )
    assert (
        httpx.put(
            f"{API_2_URL}/api/v1/stores/store-B/escrow",
            json={"escrow_budget_minor": 1500},
            timeout=10.0,
        ).status_code
        == 200
    )

    ev_a1 = _giftcard_redeem_event(
        card_id="gc-off-1", amount_minor=800, store_id="store-A", is_offline=True
    )
    ev_b1 = _giftcard_redeem_event(
        card_id="gc-off-1", amount_minor=800, store_id="store-B", is_offline=True
    )
    # Process ev_a1 then ev_b1 sequentially so ev_a1 takes 800, ev_b1 covers 200 + 600 loss
    httpx.post(f"{API_1_URL}/api/v1/events/batch", json={"events": [ev_a1]}, timeout=10.0)
    _wait_until_settled(db_dsn, [ev_a1["event_id"]])

    httpx.post(f"{API_2_URL}/api/v1/events/batch", json={"events": [ev_b1]}, timeout=10.0)
    _wait_until_settled(db_dsn, [ev_b1["event_id"]])

    # Second offline redeem on gc-off-1 at store-A breaches per-card offline cap (800 + 100 > 800)
    ev_a_cap_breach = _giftcard_redeem_event(
        card_id="gc-off-1", amount_minor=100, store_id="store-A", is_offline=True
    )
    # Offline redeem on gc-off-2 at store-A breaches store escrow budget (800 + 800 > 1500)
    ev_a_escrow_breach = _giftcard_redeem_event(
        card_id="gc-off-2", amount_minor=800, store_id="store-A", is_offline=True
    )
    httpx.post(
        f"{API_1_URL}/api/v1/events/batch",
        json={"events": [ev_a_cap_breach, ev_a_escrow_breach]},
        timeout=10.0,
    )
    _wait_until_settled(db_dsn, [ev_a_cap_breach["event_id"], ev_a_escrow_breach["event_id"]])

    cap_detail = httpx.get(
        f"{API_1_URL}/api/v1/events/{ev_a_cap_breach['event_id']}", timeout=10.0
    ).json()
    assert cap_detail["processing_status"] == "FAILED"
    assert "Offline card cap exceeded" in cap_detail["error_reason"]

    escrow_detail = httpx.get(
        f"{API_1_URL}/api/v1/events/{ev_a_escrow_breach['event_id']}", timeout=10.0
    ).json()
    assert escrow_detail["processing_status"] == "FAILED"
    assert "escrow budget exceeded" in escrow_detail["error_reason"]

    card = httpx.get(f"{API_1_URL}/api/v1/gift-cards/gc-off-1", timeout=10.0).json()
    assert card["balance_minor"] == 0
    assert card["overspend_total_minor"] == 600
    assert card["status"] == "DEPLETED"

    b1_detail = httpx.get(f"{API_2_URL}/api/v1/events/{ev_b1['event_id']}", timeout=10.0).json()
    lines = {ln["account_code"]: ln for ln in b1_detail["ledger_entry"]["lines"]}
    assert lines["GIFTCARD_LIABILITY"]["debit_minor"] == 200
    assert lines["GIFTCARD_OVERSPEND_LOSS"]["debit_minor"] == 600
    assert lines["GIFTCARD_CLEARING"]["credit_minor"] == 800

    rep_b = httpx.get(
        f"{API_2_URL}/api/v1/reports/daily/store-B/2026-12-04", timeout=10.0
    ).json()
    assert rep_b["giftcard_redeemed_minor"] == 800
    assert rep_b["giftcard_overspend_loss_minor"] == 600


def test_deterministic_read_model_rebuild_sha256(db_dsn: str) -> None:
    # Populate sales, return, void, late adjustment, and gift-card overspend loss
    httpx.post(
        f"{API_1_URL}/api/v1/gift-cards",
        json={"card_id": "gc-rebuild", "amount_minor": 300, "offline_cap_minor": 1000},
        timeout=10.0,
    )
    t_day1 = datetime(2026, 12, 4, 14, 0, tzinfo=timezone.utc)
    sale_keep = _sale_event(subtotal_minor=1500, tax_minor=120, event_time=t_day1)
    sale_void_target_id = uuid4()
    sale_void_target = _sale_event(
        event_id=sale_void_target_id, subtotal_minor=900, tax_minor=72, event_time=t_day1
    )
    ret = _return_event(
        parent_event_id=UUID(sale_keep["event_id"]),
        subtotal_minor=500,
        tax_minor=40,
        event_time=t_day1,
    )
    void_ev = {
        "event_id": str(uuid4()),
        "event_type": "void",
        "parent_event_id": str(sale_void_target_id),
        "store_id": "store-001",
        "terminal_id": "term-01",
        "event_time": t_day1.isoformat(),
        "currency": "USD",
        "is_offline": False,
        "total_minor": 972,
    }
    gc_ev = _giftcard_redeem_event(
        card_id="gc-rebuild", amount_minor=700, is_offline=True, event_time=t_day1
    )

    httpx.post(
        f"{API_1_URL}/api/v1/events/batch",
        json={"events": [sale_keep, sale_void_target, ret, void_ev, gc_ev]},
        timeout=10.0,
    )
    _wait_until_settled(
        db_dsn,
        [
            sale_keep["event_id"],
            sale_void_target["event_id"],
            ret["event_id"],
            void_ev["event_id"],
            gc_ev["event_id"],
        ],
    )

    # Top up gc-rebuild AFTER overspend to prove rebuild reads historical ledger_lines, not mutable card balance
    httpx.post(
        f"{API_2_URL}/api/v1/gift-cards",
        json={"card_id": "gc-rebuild", "amount_minor": 5000},
        timeout=10.0,
    )

    # Close Day 1 and post a late adjustment on Day 2
    httpx.post(
        f"{API_1_URL}/api/v1/stores/store-001/business-days/2026-12-04/close",
        timeout=10.0,
    )
    late_sale = _sale_event(subtotal_minor=400, tax_minor=32, event_time=t_day1)
    httpx.post(f"{API_2_URL}/api/v1/events/batch", json={"events": [late_sale]}, timeout=10.0)
    _wait_until_settled(db_dsn, [late_sale["event_id"]])

    rebuild_resp = httpx.post(
        f"{API_1_URL}/api/v1/admin/rebuild-read-models",
        timeout=10.0,
    )
    assert rebuild_resp.status_code == 200
    body = rebuild_resp.json()
    assert body["matched"] is True
    assert body["before_hash"] == body["after_hash"]
    assert body["rows_rebuilt"] == 2
