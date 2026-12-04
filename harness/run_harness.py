from __future__ import annotations

import argparse
import asyncio
import os
import sys

import psycopg

from harness.generator import PRESETS, generate_workload
from harness.invariant_checker import verify_all_invariants
from harness.load_test import run_load_test


def _reset_database(dsn: str) -> None:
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


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Offline-First POS Ledger Fleet Simulator & Invariant Verifier"
    )
    parser.add_argument(
        "--preset",
        choices=sorted(PRESETS.keys()),
        default="quick",
        help="Workload scale preset (quick or full)",
    )
    parser.add_argument("--stores", type=int, default=None, help="Number of stores")
    parser.add_argument("--terminals", type=int, default=None, help="Number of terminals")
    parser.add_argument("--events", type=int, default=None, help="Number of unique events")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    parser.add_argument(
        "--concurrency",
        type=int,
        default=32,
        help="Max concurrent in-flight HTTP batch uploads",
    )
    parser.add_argument(
        "--drain-timeout",
        type=float,
        default=240.0,
        help="Max seconds to wait for worker queue drain per wave",
    )
    parser.add_argument(
        "--api-urls",
        nargs="+",
        default=os.getenv(
            "HARNESS_API_URLS", "http://localhost:8001,http://localhost:8002"
        ).split(","),
        help="API replica base URLs",
    )
    parser.add_argument(
        "--dsn",
        default=os.getenv(
            "HARNESS_DATABASE_URL",
            "postgresql://ledger_user:ledger_pass@localhost:5432/pos_ledger",
        ),
        help="PostgreSQL connection DSN",
    )
    parser.add_argument(
        "--no-reset",
        action="store_true",
        help="Skip truncating database tables before running the harness",
    )
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    preset_cfg = PRESETS[args.preset]
    stores = args.stores if args.stores is not None else preset_cfg["stores"]
    terminals = args.terminals if args.terminals is not None else preset_cfg["terminals"]
    events = args.events if args.events is not None else preset_cfg["events"]
    api_urls = [u.strip().rstrip("/") for u in args.api_urls if u.strip()]

    print(
        f"=== POS Ledger Harness (preset={args.preset}, stores={stores}, "
        f"terminals={terminals}, target_events={events}, seed={args.seed}) ==="
    )
    if not args.no_reset:
        print("Resetting database tables...")
        _reset_database(args.dsn)

    print("Generating deterministic POS fleet workload and ground-truth oracle...")
    workload = generate_workload(
        seed=args.seed,
        stores=stores,
        terminals=terminals,
        total_events=events,
    )
    print(
        f"Generated {workload.unique_events_count} unique events "
        f"({workload.oracle.total_submissions} total submissions across "
        f"{len(workload.wave1_batches) + len(workload.wave2_batches)} batches; "
        f"api_urls={api_urls})"
    )

    metrics = asyncio.run(
        run_load_test(
            workload,
            api_urls=api_urls,
            dsn=args.dsn,
            concurrency=args.concurrency,
            drain_timeout_s=args.drain_timeout,
        )
    )

    print("\n--- Load Test & Reconnect-Storm Metrics ---")
    print(f"Stores / Terminals        : {metrics.stores} / {metrics.terminals}")
    print(f"Unique / Submitted Events : {metrics.unique_events} / {metrics.total_submissions}")
    print(f"HTTP Batches (Dual-Replica): {metrics.batches_sent} ({metrics.dual_replica_batches})")
    print(
        f"Acks (accepted/dup/rej)   : {metrics.accepted} / {metrics.duplicate} / {metrics.rejected}"
    )
    print(f"HTTP 5xx Errors           : {metrics.http_5xx}")
    print(
        f"Ingestion Throughput      : {metrics.ingestion_throughput_eps:.1f} events/sec "
        f"({metrics.ingestion_elapsed_s:.2f}s)"
    )
    print(
        f"End-to-End Throughput     : {metrics.end_to_end_throughput_eps:.1f} events/sec "
        f"({metrics.end_to_end_elapsed_s:.2f}s incl. drain + day close)"
    )
    print(
        f"Batch Latency (p50/p95/p99): {metrics.latency_p50_ms:.1f} ms / "
        f"{metrics.latency_p95_ms:.1f} ms / {metrics.latency_p99_ms:.1f} ms"
    )

    print("\n--- Post-Run Financial & Distributed Invariants ---")
    inv_results = verify_all_invariants(
        dsn=args.dsn,
        api_url=api_urls[0],
        oracle=workload.oracle,
    )
    all_passed = metrics.http_5xx == 0
    for res in inv_results:
        tag = "PASS" if res.passed else "FAIL"
        if not res.passed:
            all_passed = False
        print(f"[{tag}] {res.name}: {res.detail}")

    passed_cnt = sum(1 for r in inv_results if r.passed)
    print(f"\nSummary: {passed_cnt}/{len(inv_results)} invariants passed.")
    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
