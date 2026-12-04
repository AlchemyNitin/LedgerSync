from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import hashlib
from typing import Sequence
from uuid import UUID

import httpx
import psycopg
from psycopg.rows import dict_row

from harness.generator import HarnessOracle


@dataclass(frozen=True)
class InvariantResult:
    name: str
    passed: bool
    detail: str


def _canonical_summary_sha256(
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
    line = (
        f"{store_id}|{accounting_date.isoformat()}|{currency}|"
        f"{gross_sales_minor}|{returns_minor}|{voids_minor}|{net_sales_minor}|"
        f"{tax_minor}|{giftcard_redeemed_minor}|{giftcard_overspend_loss_minor}|"
        f"{late_adjustments_net_minor}|{event_count}\n"
    )
    return hashlib.sha256(line.encode("utf-8")).hexdigest()


def verify_all_invariants(
    *,
    dsn: str,
    api_url: str,
    oracle: HarnessOracle,
    closed_date: date = date(2026, 12, 4),
) -> list[InvariantResult]:
    """Run all 7 mandatory distributed and financial invariant checks."""
    results: list[InvariantResult] = []

    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        # 1. Exactly-once financial effects
        dup_raw = conn.execute(
            "SELECT COUNT(*) AS cnt FROM (SELECT event_id FROM raw_events GROUP BY event_id HAVING COUNT(*) > 1) s"
        ).fetchone()["cnt"]
        raw_total = conn.execute("SELECT COUNT(*) AS cnt FROM raw_events").fetchone()["cnt"]
        dup_ledger = conn.execute(
            "SELECT COUNT(*) AS cnt FROM (SELECT event_id FROM ledger_entries GROUP BY event_id HAVING COUNT(*) > 1) s"
        ).fetchone()["cnt"]
        missing_ledger = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM raw_events r
            LEFT JOIN ledger_entries le ON le.event_id = r.event_id
            WHERE r.processing_status = 'PROCESSED'
              AND r.event_type IN ('sale', 'return', 'void', 'giftcard_redeem')
              AND le.id IS NULL
            """
        ).fetchone()["cnt"]
        spurious_ledger = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM ledger_entries le
            JOIN raw_events r ON r.event_id = le.event_id
            WHERE r.processing_status <> 'PROCESSED'
               OR r.event_type NOT IN ('sale', 'return', 'void', 'giftcard_redeem')
            """
        ).fetchone()["cnt"]

        inv1_ok = (
            dup_raw == 0
            and raw_total == len(oracle.unique_event_ids)
            and dup_ledger == 0
            and missing_ledger == 0
            and spurious_ledger == 0
        )
        results.append(
            InvariantResult(
                name="1. Exactly-once financial effects",
                passed=inv1_ok,
                detail=(
                    f"raw_events={raw_total}/{len(oracle.unique_event_ids)}, "
                    f"dup_raw={dup_raw}, dup_ledger={dup_ledger}, "
                    f"missing_ledger={missing_ledger}, spurious_ledger={spurious_ledger}"
                ),
            )
        )

        # 2. Double-entry accounting balance
        few_lines = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM (
                SELECT le.id
                FROM ledger_entries le
                LEFT JOIN ledger_lines ll ON ll.entry_id = le.id
                GROUP BY le.id
                HAVING COUNT(ll.id) < 2
            ) s
            """
        ).fetchone()["cnt"]
        unbalanced = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM (
                SELECT entry_id
                FROM ledger_lines
                GROUP BY entry_id
                HAVING SUM(debit_minor) <> SUM(credit_minor)
            ) s
            """
        ).fetchone()["cnt"]
        trial = conn.execute(
            """
            SELECT
                COALESCE(SUM(debit_minor), 0)::BIGINT AS debits,
                COALESCE(SUM(credit_minor), 0)::BIGINT AS credits
            FROM ledger_lines
            """
        ).fetchone()
        inv2_ok = (
            few_lines == 0
            and unbalanced == 0
            and trial["debits"] == trial["credits"]
        )
        results.append(
            InvariantResult(
                name="2. Double-entry accounting balance",
                passed=inv2_ok,
                detail=(
                    f"entries_lt_2_lines={few_lines}, unbalanced_entries={unbalanced}, "
                    f"global_debits={trial['debits']}, global_credits={trial['credits']}"
                ),
            )
        )

        # 3. Closed-day immutability
        closed_days = conn.execute(
            """
            SELECT store_id, accounting_date, closed_at, closed_snapshot_hash
            FROM business_days
            WHERE status = 'CLOSED'
            ORDER BY store_id, accounting_date
            """
        ).fetchall()
        hash_mismatches = 0
        for bd in closed_days:
            row = conn.execute(
                """
                SELECT store_id, accounting_date, currency,
                       gross_sales_minor, returns_minor, voids_minor, net_sales_minor,
                       tax_minor, giftcard_redeemed_minor, giftcard_overspend_loss_minor,
                       late_adjustments_net_minor, event_count
                FROM daily_sales_summary
                WHERE store_id = %s AND accounting_date = %s
                """,
                (bd["store_id"], bd["accounting_date"]),
            ).fetchone()
            if row is None:
                recomputed = _canonical_summary_sha256(
                    store_id=bd["store_id"],
                    accounting_date=bd["accounting_date"],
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
                recomputed = _canonical_summary_sha256(**row)
            if recomputed != bd["closed_snapshot_hash"]:
                hash_mismatches += 1

        late_mutations = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM ledger_entries le
            JOIN business_days bd
              ON bd.store_id = le.store_id
             AND bd.accounting_date = le.accounting_date
            WHERE bd.status = 'CLOSED'
              AND le.created_at > bd.closed_at
            """
        ).fetchone()["cnt"]
        closed_day1_count = sum(
            1 for bd in closed_days if bd["accounting_date"] == closed_date
        )
        inv3_ok = (
            hash_mismatches == 0
            and late_mutations == 0
            and closed_day1_count == len(oracle.closed_stores_day1)
        )
        results.append(
            InvariantResult(
                name="3. Closed-day immutability",
                passed=inv3_ok,
                detail=(
                    f"closed_days_checked={len(closed_days)}, "
                    f"day1_closed={closed_day1_count}/{len(oracle.closed_stores_day1)}, "
                    f"snapshot_mismatches={hash_mismatches}, post_close_entries={late_mutations}"
                ),
            )
        )

        # 4. Orphan resolution integrity
        unresolved_with_parent = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM orphan_events o
            JOIN raw_events p ON p.event_id = o.parent_event_id
            WHERE o.status = 'PENDING_PARENT'
              AND p.event_type = 'sale'
              AND p.processing_status = 'PROCESSED'
            """
        ).fetchone()["cnt"]
        perm_bad = 0
        if oracle.permanent_orphan_ids:
            perm_rows = conn.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM raw_events
                WHERE event_id = ANY(%s::uuid[])
                  AND processing_status = 'PROCESSED'
                """,
                (
                    [UUID(eid) for eid in oracle.permanent_orphan_ids],
                ),
            ).fetchone()["cnt"]
            perm_bad = int(perm_rows)

        inv4_ok = unresolved_with_parent == 0 and perm_bad == 0
        results.append(
            InvariantResult(
                name="4. Orphan resolution integrity",
                passed=inv4_ok,
                detail=(
                    f"stuck_orphans_with_processed_parent={unresolved_with_parent}, "
                    f"permanent_orphans_count={len(oracle.permanent_orphan_ids)}, "
                    f"unexpected_processed_perm={perm_bad}"
                ),
            )
        )

        # 5. Provable gift-card overspend bounds
        neg_cards = conn.execute(
            "SELECT COUNT(*) AS cnt FROM gift_cards WHERE balance_minor < 0"
        ).fetchone()["cnt"]
        escrow_breaches = conn.execute(
            "SELECT COUNT(*) AS cnt FROM store_gift_card_escrow WHERE escrow_used_minor > escrow_budget_minor"
        ).fetchone()["cnt"]
        card_cap_breaches = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM store_card_offline_usage u
            JOIN gift_cards g ON g.card_id = u.card_id
            WHERE u.offline_spent_minor > g.offline_cap_minor
            """
        ).fetchone()["cnt"]

        card_overspend_sum = conn.execute(
            "SELECT COALESCE(SUM(overspend_total_minor), 0)::BIGINT AS s FROM gift_cards"
        ).fetchone()["s"]
        escrow_loss_sum = conn.execute(
            "SELECT COALESCE(SUM(overspend_loss_minor), 0)::BIGINT AS s FROM store_gift_card_escrow"
        ).fetchone()["s"]
        ledger_loss_sum = conn.execute(
            """
            SELECT COALESCE(SUM(debit_minor), 0)::BIGINT AS s
            FROM ledger_lines
            WHERE account_code = 'GIFTCARD_OVERSPEND_LOSS'
            """
        ).fetchone()["s"]
        total_escrow_budget = conn.execute(
            "SELECT COALESCE(SUM(escrow_budget_minor), 0)::BIGINT AS s FROM store_gift_card_escrow"
        ).fetchone()["s"]

        num_stores = len(oracle.store_escrow_budgets)
        per_card_bound_violations = 0
        card_rows = conn.execute(
            "SELECT card_id, offline_cap_minor, overspend_total_minor FROM gift_cards"
        ).fetchall()
        for c in card_rows:
            init_bal = oracle.gift_cards_seeded.get(c["card_id"], {}).get("balance_minor", 0)
            theoretical_cap = max(
                0,
                min(num_stores * int(c["offline_cap_minor"]), int(total_escrow_budget))
                - int(init_bal),
            )
            if int(c["overspend_total_minor"]) > theoretical_cap:
                per_card_bound_violations += 1

        inv5_ok = (
            neg_cards == 0
            and escrow_breaches == 0
            and card_cap_breaches == 0
            and per_card_bound_violations == 0
            and card_overspend_sum == escrow_loss_sum == ledger_loss_sum
            and card_overspend_sum <= total_escrow_budget
        )
        results.append(
            InvariantResult(
                name="5. Provable gift-card overspend bounds",
                passed=inv5_ok,
                detail=(
                    f"neg_cards={neg_cards}, escrow_breaches={escrow_breaches}, "
                    f"cap_breaches={card_cap_breaches}, card_bound_violations={per_card_bound_violations}, "
                    f"overspend_loss={card_overspend_sum} <= max_escrow_budget={total_escrow_budget}"
                ),
            )
        )

        # 6. CRDT loyalty convergence vs independent ground-truth oracle
        db_loyalty_rows = conn.execute(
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
        db_loyalty = {r["customer_id"]: r for r in db_loyalty_rows}

        loyalty_mismatches = 0
        if set(db_loyalty.keys()) != set(oracle.loyalty_oracle.keys()):
            loyalty_mismatches += abs(len(db_loyalty) - len(oracle.loyalty_oracle)) + 1
        for cid, exp in oracle.loyalty_oracle.items():
            actual = db_loyalty.get(cid)
            if actual is None:
                loyalty_mismatches += 1
                continue
            if (
                int(actual["p_total"]) != exp["p_total"]
                or int(actual["n_total"]) != exp["n_total"]
                or int(actual["net_balance"]) != exp["net_balance"]
                or int(actual["available_balance"]) != exp["available_balance"]
                or int(actual["op_count"]) != exp["op_count"]
            ):
                loyalty_mismatches += 1

        inv6_ok = loyalty_mismatches == 0
        results.append(
            InvariantResult(
                name="6. CRDT loyalty convergence",
                passed=inv6_ok,
                detail=(
                    f"customers_verified={len(oracle.loyalty_oracle)}, "
                    f"mismatches={loyalty_mismatches}"
                ),
            )
        )

    # 7. Deterministic read-model rebuild (full & snapshot-accelerated)
    with httpx.Client(timeout=60.0) as client:
        snap_resp = client.post(f"{api_url}/api/v1/admin/snapshots")
        snap_resp.raise_for_status()

        full_resp = client.post(
            f"{api_url}/api/v1/admin/rebuild-read-models",
            params={"use_snapshot": "false"},
        )
        full_resp.raise_for_status()
        full_body = full_resp.json()

        snap_rebuild_resp = client.post(
            f"{api_url}/api/v1/admin/rebuild-read-models",
            params={"use_snapshot": "true"},
        )
        snap_rebuild_resp.raise_for_status()
        snap_body = snap_rebuild_resp.json()

    inv7_ok = (
        bool(full_body["matched"])
        and bool(snap_body["matched"])
        and full_body["after_daily_summary_hash"] == snap_body["after_daily_summary_hash"]
        and full_body["after_loyalty_hash"] == snap_body["after_loyalty_hash"]
    )
    results.append(
        InvariantResult(
            name="7. Deterministic SHA-256 read-model rebuild",
            passed=inv7_ok,
            detail=(
                f"full_matched={full_body['matched']}, snap_matched={snap_body['matched']}, "
                f"daily_hash={full_body['after_daily_summary_hash'][:12]}..., "
                f"loyalty_hash={full_body['after_loyalty_hash'][:12]}..."
            ),
        )
    )

    return results
