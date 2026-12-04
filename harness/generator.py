from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import random
from typing import Any
from uuid import UUID

PRESETS: dict[str, dict[str, int]] = {
    "quick": {"stores": 10, "terminals": 80, "events": 1500},
    "full": {"stores": 300, "terminals": 2400, "events": 15000},
}


@dataclass(frozen=True)
class BatchSpec:
    """One batch payload to upload, optionally duplicated simultaneously across replicas."""

    events: list[dict[str, Any]]
    dual_replica: bool = False
    is_reconnect_burst: bool = False


@dataclass
class HarnessOracle:
    """Independent ground-truth expectations computed strictly from generated events."""

    unique_event_ids: set[str] = field(default_factory=set)
    loyalty_oracle: dict[str, dict[str, int]] = field(default_factory=dict)
    gift_cards_seeded: dict[str, dict[str, int]] = field(default_factory=dict)
    online_card_ids: set[str] = field(default_factory=set)
    offline_card_ids: set[str] = field(default_factory=set)
    store_escrow_budgets: dict[str, int] = field(default_factory=dict)
    permanent_orphan_ids: set[str] = field(default_factory=set)
    closed_stores_day1: list[str] = field(default_factory=list)
    total_submissions: int = 0
    expected_duplicates: int = 0


@dataclass
class GeneratedWorkload:
    seed: int
    stores: int
    terminals: int
    unique_events_count: int
    wave1_batches: list[BatchSpec]
    wave2_batches: list[BatchSpec]
    oracle: HarnessOracle


def _deterministic_uuid(rng: random.Random) -> UUID:
    return UUID(int=rng.getrandbits(128), version=4)


def _chunk_events(
    rng: random.Random,
    events: list[dict[str, Any]],
    *,
    min_batch: int = 50,
    max_batch: int = 250,
    same_batch_dup_rate: float = 0.04,
    cross_batch_dup_rate: float = 0.04,
    dual_replica_rate: float = 0.12,
    is_reconnect_burst: bool = False,
) -> tuple[list[BatchSpec], int, int]:
    """Slice events into upload batches with realistic same-batch/cross-batch duplicates."""
    batches: list[BatchSpec] = []
    seen_for_cross_dup: list[dict[str, Any]] = []
    total_submissions = 0
    expected_dups = 0

    idx = 0
    while idx < len(events):
        size = rng.randint(min_batch, max_batch)
        chunk = list(events[idx : idx + size])
        idx += size

        batch_items = list(chunk)
        # Same-batch duplicates
        for ev in chunk:
            if rng.random() < same_batch_dup_rate:
                batch_items.append(ev)
                expected_dups += 1

        # Cross-batch duplicates from previously emitted chunks
        if seen_for_cross_dup and rng.random() < 0.35:
            dup_count = max(1, int(len(chunk) * cross_batch_dup_rate))
            for dup_ev in rng.sample(seen_for_cross_dup, k=min(dup_count, len(seen_for_cross_dup))):
                batch_items.append(dup_ev)
                expected_dups += 1

        rng.shuffle(batch_items)
        seen_for_cross_dup.extend(chunk)
        if len(seen_for_cross_dup) > 2000:
            seen_for_cross_dup = seen_for_cross_dup[-2000:]

        dual = rng.random() < dual_replica_rate
        batches.append(
            BatchSpec(
                events=batch_items,
                dual_replica=dual,
                is_reconnect_burst=is_reconnect_burst,
            )
        )
        total_submissions += len(batch_items) * (2 if dual else 1)
        if dual:
            expected_dups += len(batch_items)

    return batches, total_submissions, expected_dups


def generate_workload(
    *,
    seed: int = 42,
    stores: int = 10,
    terminals: int = 80,
    total_events: int = 1500,
) -> GeneratedWorkload:
    """Generate a deterministic multi-day, multi-store POS fleet workload + oracle."""
    if stores < 1 or terminals < 1 or total_events < stores:
        raise ValueError("Require stores >= 1, terminals >= 1, and total_events >= stores")

    rng = random.Random(seed)
    oracle = HarnessOracle()

    store_ids = [f"store-{i + 1:03d}" for i in range(stores)]
    terminal_pool: list[tuple[str, str]] = []
    for t in range(terminals):
        terminal_pool.append((store_ids[t % stores], f"term-{t + 1:04d}"))
    store_terminals: dict[str, list[str]] = {s: [] for s in store_ids}
    for s_id, t_id in terminal_pool:
        store_terminals[s_id].append(t_id)

    for s_id in store_ids:
        oracle.store_escrow_budgets[s_id] = 50_000

    # Gift cards: online contention cards + multi-store offline cards
    num_online_cards = max(4, stores // 10)
    num_offline_cards = max(8, stores // 5)
    online_cards = [f"gc-on-{i + 1:03d}" for i in range(num_online_cards)]
    offline_cards = [f"gc-off-{i + 1:03d}" for i in range(num_offline_cards)]

    for cid in online_cards:
        oracle.gift_cards_seeded[cid] = {"balance_minor": 3000, "offline_cap_minor": 1000}
        oracle.online_card_ids.add(cid)
    for cid in offline_cards:
        oracle.gift_cards_seeded[cid] = {"balance_minor": 8000, "offline_cap_minor": 2500}
        oracle.offline_card_ids.add(cid)

    # Loyalty customers shared across stores
    num_customers = max(20, stores)
    customer_ids = [f"cust-{i + 1:04d}" for i in range(num_customers)]

    day1_base = datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc)
    day2_base = datetime(2026, 12, 5, 4, 0, tzinfo=timezone.utc)

    wave1_target = max(stores, int(total_events * 0.75))
    wave2_target = total_events - wave1_target

    wave1_online: list[dict[str, Any]] = []
    wave1_offline: list[dict[str, Any]] = []
    wave2_events: list[dict[str, Any]] = []
    delayed_wave2_parents: list[dict[str, Any]] = []

    # Track generated sales so returns/voids reference real sales cleanly
    wave1_sales: list[dict[str, Any]] = []
    voided_sales: set[str] = set()
    returned_sales: dict[str, tuple[int, int]] = {}  # sale_id -> (cum_sub, cum_tax)

    # Track per-(store, card) and per-store offline spend so compliant offline events
    # stay bounded while 1-2% test cap/escrow rejection cleanly
    offline_card_store_spent: dict[tuple[str, str], int] = {}
    offline_store_spent: dict[str, int] = {s: 0 for s in store_ids}

    def _record_oracle(ev: dict[str, Any]) -> None:
        eid = ev["event_id"]
        if eid in oracle.unique_event_ids:
            return
        oracle.unique_event_ids.add(eid)
        et = ev["event_type"]
        if et in ("loyalty_earn", "loyalty_burn"):
            cid = ev["customer_id"]
            acct = oracle.loyalty_oracle.setdefault(
                cid,
                {
                    "p_total": 0,
                    "n_total": 0,
                    "net_balance": 0,
                    "available_balance": 0,
                    "op_count": 0,
                },
            )
            pts = int(ev["points"])
            if et == "loyalty_earn":
                acct["p_total"] += pts
            else:
                acct["n_total"] += pts
            acct["net_balance"] = acct["p_total"] - acct["n_total"]
            acct["available_balance"] = max(0, acct["net_balance"])
            acct["op_count"] += 1

    def _make_sale(
        store_id: str,
        terminal_id: str,
        ev_time: datetime,
        is_offline: bool,
    ) -> dict[str, Any]:
        sub = rng.randint(500, 15000)
        tax = (sub * 8) // 100
        ev = {
            "event_id": str(_deterministic_uuid(rng)),
            "event_type": "sale",
            "store_id": store_id,
            "terminal_id": terminal_id,
            "event_time": ev_time.isoformat(),
            "currency": "USD",
            "is_offline": is_offline,
            "subtotal_minor": sub,
            "tax_minor": tax,
            "total_minor": sub + tax,
        }
        _record_oracle(ev)
        return ev

    # 1. Guarantee >= 1 Day 1 sale per store so every store opens Day 1 cleanly
    for s_id in store_ids:
        t_id = store_terminals[s_id][0]
        sale_ev = _make_sale(
            s_id,
            t_id,
            day1_base + timedelta(minutes=rng.randint(0, 600)),
            is_offline=False,
        )
        wave1_sales.append(sale_ev)
        wave1_online.append(sale_ev)

    oracle.closed_stores_day1 = list(store_ids)

    # 2. Generate remaining Wave 1 events (including 6-hour offline buffering & OOO orphans)
    while len(oracle.unique_event_ids) < wave1_target:
        s_id = rng.choice(store_ids)
        t_id = rng.choice(store_terminals[s_id])
        # 45% offline (buffered during up to 6-hour outage window 19:00Z..01:50Z)
        is_offline = rng.random() < 0.45
        if is_offline:
            ev_time = datetime(2026, 12, 4, 19, 50, tzinfo=timezone.utc) + timedelta(
                minutes=rng.randint(0, 355)
            )
        else:
            ev_time = day1_base + timedelta(minutes=rng.randint(0, 880))

        roll = rng.random()
        if roll < 0.50:
            sale_ev = _make_sale(s_id, t_id, ev_time, is_offline)
            wave1_sales.append(sale_ev)
            (wave1_offline if is_offline else wave1_online).append(sale_ev)

        elif roll < 0.62 and wave1_sales:
            # Return (either referencing an existing sale, or out-of-order before parent sale!)
            if rng.random() < 0.25 and len(oracle.unique_event_ids) < wave1_target - 1:
                # Out-of-order return emitted in Wave 1 whose parent sale arrives later
                # (half later in Wave 1, half delayed until Wave 2 after Day 1 closes!)
                parent_sale = _make_sale(
                    s_id,
                    t_id,
                    ev_time - timedelta(minutes=10),
                    is_offline=True,
                )
                ret_sub = max(100, parent_sale["subtotal_minor"] // 2)
                ret_tax = max(0, parent_sale["tax_minor"] // 2)
                ret_ev = {
                    "event_id": str(_deterministic_uuid(rng)),
                    "event_type": "return",
                    "parent_event_id": parent_sale["event_id"],
                    "store_id": s_id,
                    "terminal_id": t_id,
                    "event_time": ev_time.isoformat(),
                    "currency": "USD",
                    "is_offline": is_offline,
                    "subtotal_minor": ret_sub,
                    "tax_minor": ret_tax,
                    "total_minor": ret_sub + ret_tax,
                }
                _record_oracle(ret_ev)
                returned_sales[parent_sale["event_id"]] = (ret_sub, ret_tax)
                # Emit return FIRST
                (wave1_offline if is_offline else wave1_online).append(ret_ev)
                if rng.random() < 0.40:
                    delayed_wave2_parents.append(parent_sale)
                else:
                    wave1_offline.append(parent_sale)
            elif len(oracle.permanent_orphan_ids) < max(2, stores // 25):
                # Permanent orphan to leave PARKED_ORPHAN
                ret_ev = {
                    "event_id": str(_deterministic_uuid(rng)),
                    "event_type": "return",
                    "parent_event_id": str(_deterministic_uuid(rng)),
                    "store_id": s_id,
                    "terminal_id": t_id,
                    "event_time": ev_time.isoformat(),
                    "currency": "USD",
                    "is_offline": True,
                    "subtotal_minor": 250,
                    "tax_minor": 20,
                    "total_minor": 270,
                }
                _record_oracle(ret_ev)
                oracle.permanent_orphan_ids.add(ret_ev["event_id"])
                wave1_offline.append(ret_ev)
            else:
                parent = rng.choice(wave1_sales)
                pid = parent["event_id"]
                if pid in voided_sales:
                    continue
                used_sub, used_tax = returned_sales.get(pid, (0, 0))
                rem_sub = parent["subtotal_minor"] - used_sub
                rem_tax = parent["tax_minor"] - used_tax
                if rem_sub < 100:
                    continue
                ret_sub = rng.randint(100, rem_sub)
                ret_tax = min(rem_tax, (ret_sub * 8) // 100)
                ret_ev = {
                    "event_id": str(_deterministic_uuid(rng)),
                    "event_type": "return",
                    "parent_event_id": pid,
                    "store_id": parent["store_id"],
                    "terminal_id": rng.choice(store_terminals[parent["store_id"]]),
                    "event_time": ev_time.isoformat(),
                    "currency": "USD",
                    "is_offline": is_offline,
                    "subtotal_minor": ret_sub,
                    "tax_minor": ret_tax,
                    "total_minor": ret_sub + ret_tax,
                }
                _record_oracle(ret_ev)
                returned_sales[pid] = (used_sub + ret_sub, used_tax + ret_tax)
                (wave1_offline if is_offline else wave1_online).append(ret_ev)

        elif roll < 0.68 and wave1_sales:
            parent = rng.choice(wave1_sales)
            pid = parent["event_id"]
            if pid in voided_sales or pid in returned_sales:
                continue
            voided_sales.add(pid)
            void_ev = {
                "event_id": str(_deterministic_uuid(rng)),
                "event_type": "void",
                "parent_event_id": pid,
                "store_id": parent["store_id"],
                "terminal_id": rng.choice(store_terminals[parent["store_id"]]),
                "event_time": ev_time.isoformat(),
                "currency": "USD",
                "is_offline": is_offline,
                "total_minor": parent["total_minor"],
                "reason": "Register void",
            }
            _record_oracle(void_ev)
            (wave1_offline if is_offline else wave1_online).append(void_ev)

        elif roll < 0.80:
            # Gift card redeem: online contention vs multi-store offline escrow
            if is_offline:
                cid = rng.choice(offline_cards)
                amt = rng.choice([500, 800, 1000, 1200])
                key = (s_id, cid)
                cap = oracle.gift_cards_seeded[cid]["offline_cap_minor"]
                budget = oracle.store_escrow_budgets[s_id]
                if (
                    offline_card_store_spent.get(key, 0) + amt <= cap
                    and offline_store_spent[s_id] + amt <= budget
                ):
                    offline_card_store_spent[key] = offline_card_store_spent.get(key, 0) + amt
                    offline_store_spent[s_id] += amt
                else:
                    # Leave a small number of intentional cap/escrow breach tests (~5%)
                    if rng.random() > 0.05:
                        continue
            else:
                cid = rng.choice(online_cards)
                amt = rng.choice([400, 600, 900])

            gc_ev = {
                "event_id": str(_deterministic_uuid(rng)),
                "event_type": "giftcard_redeem",
                "store_id": s_id,
                "terminal_id": t_id,
                "event_time": ev_time.isoformat(),
                "currency": "USD",
                "is_offline": is_offline,
                "card_id": cid,
                "amount_minor": amt,
            }
            _record_oracle(gc_ev)
            (wave1_offline if is_offline else wave1_online).append(gc_ev)

        else:
            # CRDT Loyalty earn / burn (with intentional burn-before-earn mix)
            cid = rng.choice(customer_ids)
            ev_type = "loyalty_earn" if rng.random() < 0.62 else "loyalty_burn"
            pts = rng.randint(25, 400)
            loy_ev = {
                "event_id": str(_deterministic_uuid(rng)),
                "event_type": ev_type,
                "store_id": s_id,
                "terminal_id": t_id,
                "event_time": ev_time.isoformat(),
                "currency": "USD",
                "is_offline": is_offline,
                "customer_id": cid,
                "points": pts,
            }
            _record_oracle(loy_ev)
            (wave1_offline if is_offline else wave1_online).append(loy_ev)

    # 3. Wave 2: Day 2 traffic + delayed Day 1 events (up to 48h late!) + held parents
    wave2_events.extend(delayed_wave2_parents)
    while len(oracle.unique_event_ids) < wave1_target + wave2_target:
        s_id = rng.choice(store_ids)
        t_id = rng.choice(store_terminals[s_id])
        # 35% of Wave 2 are delayed Day-1 events arriving after Day 1 closed
        is_delayed = rng.random() < 0.35
        if is_delayed:
            ev_time = datetime(2026, 12, 4, 21, 0, tzinfo=timezone.utc) + timedelta(
                minutes=rng.randint(0, 270)
            )
            is_offline = True
        else:
            ev_time = day2_base + timedelta(minutes=rng.randint(0, 900))
            is_offline = rng.random() < 0.30

        roll = rng.random()
        if roll < 0.55:
            sale_ev = _make_sale(s_id, t_id, ev_time, is_offline)
            wave2_events.append(sale_ev)
        elif roll < 0.72:
            cid = rng.choice(offline_cards if is_offline else online_cards)
            amt = rng.choice([300, 500, 700])
            gc_ev = {
                "event_id": str(_deterministic_uuid(rng)),
                "event_type": "giftcard_redeem",
                "store_id": s_id,
                "terminal_id": t_id,
                "event_time": ev_time.isoformat(),
                "currency": "USD",
                "is_offline": is_offline,
                "card_id": cid,
                "amount_minor": amt,
            }
            _record_oracle(gc_ev)
            wave2_events.append(gc_ev)
        else:
            cid = rng.choice(customer_ids)
            ev_type = "loyalty_earn" if rng.random() < 0.65 else "loyalty_burn"
            pts = rng.randint(25, 350)
            loy_ev = {
                "event_id": str(_deterministic_uuid(rng)),
                "event_type": ev_type,
                "store_id": s_id,
                "terminal_id": t_id,
                "event_time": ev_time.isoformat(),
                "currency": "USD",
                "is_offline": is_offline,
                "customer_id": cid,
                "points": pts,
            }
            _record_oracle(loy_ev)
            wave2_events.append(loy_ev)

    # Shuffle offline events slightly to simulate terminal reconnect bursts arriving out of order
    rng.shuffle(wave1_offline)
    rng.shuffle(wave2_events)

    w1_on_batches, s1, d1 = _chunk_events(
        rng, wave1_online, min_batch=40, max_batch=120, is_reconnect_burst=False
    )
    w1_off_batches, s2, d2 = _chunk_events(
        rng, wave1_offline, min_batch=100, max_batch=350, is_reconnect_burst=True
    )
    wave1_batches = w1_on_batches + w1_off_batches
    rng.shuffle(wave1_batches)

    wave2_batches, s3, d3 = _chunk_events(
        rng, wave2_events, min_batch=50, max_batch=200, is_reconnect_burst=True
    )

    oracle.total_submissions = s1 + s2 + s3
    oracle.expected_duplicates = d1 + d2 + d3

    return GeneratedWorkload(
        seed=seed,
        stores=stores,
        terminals=terminals,
        unique_events_count=len(oracle.unique_event_ids),
        wave1_batches=wave1_batches,
        wave2_batches=wave2_batches,
        oracle=oracle,
    )
