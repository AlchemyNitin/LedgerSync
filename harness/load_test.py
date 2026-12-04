from __future__ import annotations

import asyncio
from dataclasses import dataclass
import math
import time
from typing import Sequence

import httpx
import psycopg

from harness.generator import BatchSpec, GeneratedWorkload


@dataclass(frozen=True)
class LoadTestMetrics:
    stores: int
    terminals: int
    unique_events: int
    total_submissions: int
    batches_sent: int
    dual_replica_batches: int
    accepted: int
    duplicate: int
    rejected: int
    http_5xx: int
    ingestion_elapsed_s: float
    end_to_end_elapsed_s: float
    ingestion_throughput_eps: float
    end_to_end_throughput_eps: float
    latency_p50_ms: float
    latency_p95_ms: float
    latency_p99_ms: float


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return sorted_vals[low]
    frac = rank - low
    return sorted_vals[low] * (1.0 - frac) + sorted_vals[high] * frac


def _count_pending_events(dsn: str) -> int:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM raw_events WHERE processing_status = 'PENDING'"
        ).fetchone()
        assert row is not None
        return int(row[0])


async def _wait_for_worker_drain(dsn: str, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        pending = await asyncio.to_thread(_count_pending_events, dsn)
        if pending == 0:
            return
        await asyncio.sleep(0.15)
    remaining = await asyncio.to_thread(_count_pending_events, dsn)
    raise TimeoutError(f"Worker did not drain PENDING events within {timeout_s}s ({remaining} left)")


async def _seed_entities(
    client: httpx.AsyncClient,
    workload: GeneratedWorkload,
    api_urls: Sequence[str],
    concurrency: int,
) -> None:
    sem = asyncio.Semaphore(concurrency)

    async def _seed_card(idx: int, card_id: str, cfg: dict[str, int]) -> None:
        base_url = api_urls[idx % len(api_urls)]
        async with sem:
            resp = await client.post(
                f"{base_url}/api/v1/gift-cards",
                json={
                    "card_id": card_id,
                    "amount_minor": cfg["balance_minor"],
                    "offline_cap_minor": cfg["offline_cap_minor"],
                },
            )
            resp.raise_for_status()

    async def _seed_escrow(idx: int, store_id: str, budget: int) -> None:
        base_url = api_urls[idx % len(api_urls)]
        async with sem:
            resp = await client.put(
                f"{base_url}/api/v1/stores/{store_id}/escrow",
                json={"escrow_budget_minor": budget},
            )
            resp.raise_for_status()

    tasks = [
        _seed_card(i, cid, cfg)
        for i, (cid, cfg) in enumerate(workload.oracle.gift_cards_seeded.items())
    ] + [
        _seed_escrow(i, sid, budget)
        for i, (sid, budget) in enumerate(workload.oracle.store_escrow_budgets.items())
    ]
    await asyncio.gather(*tasks)


async def _close_day1_stores(
    client: httpx.AsyncClient,
    store_ids: Sequence[str],
    api_urls: Sequence[str],
    concurrency: int,
) -> None:
    sem = asyncio.Semaphore(concurrency)

    async def _close_one(idx: int, store_id: str) -> None:
        base_url = api_urls[idx % len(api_urls)]
        async with sem:
            resp = await client.post(
                f"{base_url}/api/v1/stores/{store_id}/business-days/2026-12-04/close"
            )
            resp.raise_for_status()

    await asyncio.gather(*[_close_one(i, s) for i, s in enumerate(store_ids)])


async def _send_batches(
    client: httpx.AsyncClient,
    batches: Sequence[BatchSpec],
    api_urls: Sequence[str],
    concurrency: int,
) -> dict[str, object]:
    sem = asyncio.Semaphore(concurrency)
    latencies_ms: list[float] = []
    accepted = 0
    duplicate = 0
    rejected = 0
    http_5xx = 0
    http_requests = 0
    dual_batches = 0

    async def _post_one(url: str, payload: dict) -> None:
        nonlocal accepted, duplicate, rejected, http_5xx, http_requests
        async with sem:
            t0 = time.perf_counter()
            resp = await client.post(f"{url}/api/v1/events/batch", json=payload)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            latencies_ms.append(elapsed_ms)
            http_requests += 1
            if resp.status_code >= 500:
                http_5xx += 1
                return
            resp.raise_for_status()
            body = resp.json()
            accepted += int(body["accepted"])
            duplicate += int(body["duplicate"])
            rejected += int(body["rejected"])

    async def _dispatch_spec(idx: int, spec: BatchSpec) -> None:
        nonlocal dual_batches
        payload = {"events": spec.events}
        if spec.dual_replica and len(api_urls) >= 2:
            dual_batches += 1
            await asyncio.gather(
                _post_one(api_urls[0], payload),
                _post_one(api_urls[1], payload),
            )
        else:
            await _post_one(api_urls[idx % len(api_urls)], payload)

    await asyncio.gather(*[_dispatch_spec(i, b) for i, b in enumerate(batches)])
    return {
        "latencies_ms": latencies_ms,
        "accepted": accepted,
        "duplicate": duplicate,
        "rejected": rejected,
        "http_5xx": http_5xx,
        "http_requests": http_requests,
        "dual_batches": dual_batches,
    }


async def run_load_test(
    workload: GeneratedWorkload,
    *,
    api_urls: Sequence[str],
    dsn: str,
    concurrency: int = 32,
    drain_timeout_s: float = 180.0,
) -> LoadTestMetrics:
    """Execute Wave 1 reconnect storm, mid-run Day 1 close, and Wave 2 delayed uploads."""
    limits = httpx.Limits(
        max_connections=max(64, concurrency * 2),
        max_keepalive_connections=max(32, concurrency),
    )
    async with httpx.AsyncClient(limits=limits, timeout=30.0) as client:
        await _seed_entities(client, workload, api_urls, concurrency)

        e2e_start = time.perf_counter()
        w1_start = time.perf_counter()
        w1_res = await _send_batches(client, workload.wave1_batches, api_urls, concurrency)
        w1_ingest_s = time.perf_counter() - w1_start

        await _wait_for_worker_drain(dsn, drain_timeout_s)
        await _close_day1_stores(
            client, workload.oracle.closed_stores_day1, api_urls, concurrency
        )

        w2_start = time.perf_counter()
        w2_res = await _send_batches(client, workload.wave2_batches, api_urls, concurrency)
        w2_ingest_s = time.perf_counter() - w2_start

        await _wait_for_worker_drain(dsn, drain_timeout_s)
        e2e_elapsed_s = time.perf_counter() - e2e_start

    all_latencies = sorted(
        list(w1_res["latencies_ms"]) + list(w2_res["latencies_ms"])  # type: ignore[arg-type]
    )
    ingest_elapsed_s = max(1e-6, w1_ingest_s + w2_ingest_s)
    total_submissions = workload.oracle.total_submissions

    return LoadTestMetrics(
        stores=workload.stores,
        terminals=workload.terminals,
        unique_events=workload.unique_events_count,
        total_submissions=total_submissions,
        batches_sent=int(w1_res["http_requests"]) + int(w2_res["http_requests"]),  # type: ignore[arg-type]
        dual_replica_batches=int(w1_res["dual_batches"]) + int(w2_res["dual_batches"]),  # type: ignore[arg-type]
        accepted=int(w1_res["accepted"]) + int(w2_res["accepted"]),  # type: ignore[arg-type]
        duplicate=int(w1_res["duplicate"]) + int(w2_res["duplicate"]),  # type: ignore[arg-type]
        rejected=int(w1_res["rejected"]) + int(w2_res["rejected"]),  # type: ignore[arg-type]
        http_5xx=int(w1_res["http_5xx"]) + int(w2_res["http_5xx"]),  # type: ignore[arg-type]
        ingestion_elapsed_s=ingest_elapsed_s,
        end_to_end_elapsed_s=e2e_elapsed_s,
        ingestion_throughput_eps=total_submissions / ingest_elapsed_s,
        end_to_end_throughput_eps=workload.unique_events_count / max(1e-6, e2e_elapsed_s),
        latency_p50_ms=_percentile(all_latencies, 50.0),
        latency_p95_ms=_percentile(all_latencies, 95.0),
        latency_p99_ms=_percentile(all_latencies, 99.0),
    )
