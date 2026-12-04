# Offline-First POS Ledger (P2)

An offline-first, double-entry financial ledger and event ingestion engine designed for **300 retail stores and 2,400 POS terminals** operating across intermittent 6-hour network outages, reconnect upload storms, out-of-order arrivals (up to 48 hours late), and duplicated deliveries across two active API replicas.

For the full architecture, concurrency proofs, and trade-offs, see [DESIGN.md](DESIGN.md).

---

## Core Capabilities

- **Idempotent Multi-Replica Ingestion:** Two stateless FastAPI replicas (`api-1` on `:8001`, `api-2` on `:8002`) validate batches per event and perform lock-free bulk inserts (`INSERT ... ON CONFLICT (event_id) DO NOTHING`), isolating malformed items without dropping valid neighbors.
- **Double-Entry Financial Ledger:** Balanced journal entries in strict integer minor units (`BIGINT`) enforced at the database level via `DEFERRABLE INITIALLY DEFERRED` balance triggers and append-only immutability triggers.
- **Out-of-Order Orphan State Machine:** `return` and `void` events arriving before their parent `sale` park as `PENDING_PARENT`, resolve deterministically when the parent `sale` arrives (protected against concurrent worker lost-wakeups via `pg_advisory_xact_lock`), and transition to `EXPIRED_FOR_REVIEW` after 48 hours.
- **02:00 Business-Day Cutoff & Late Adjustments:** Explicit (`POST .../close`) and automatic `02:00` day closures seal `closed_snapshot_hash` on `CLOSED` days; late events book to the next `OPEN` day with `is_late_adjustment = True` without mutating closed totals.
- **Gift Card Online/Offline Protection:** Exact `SELECT ... FOR UPDATE` online deductions and bounded multi-store offline escrow (`store_gift_card_escrow` + `store_card_offline_usage`) with deficits absorbed into `GIFTCARD_OVERSPEND_LOSS`.
- **CRDT Loyalty Balances:** Idempotent, commutative PN-Counter CRDT (`loyalty_crdt_ops` + `loyalty_accounts`) converging identically regardless of event arrival order.
- **Deterministic Read-Model Rebuilds & Snapshots:** Full and snapshot-accelerated (`use_snapshot=true`) truncation and replay of `daily_sales_summary` and loyalty tables verified via canonical `ORDER BY` SHA-256 digests.

---

## Technology Stack

- **Language:** Python 3.12 (`python:3.12-slim`)
- **API & Validation:** FastAPI `0.142.3`, Pydantic v2 (`>=2.14.0`), `pydantic-settings` (`>=2.6.0`)
- **Database & Driver:** PostgreSQL 17 (`postgres:17-alpine`), Psycopg 3 (`psycopg[binary,pool]>=3.2.0`)
- **Testing & Harness:** Pytest (`>=8.3.0`), Hypothesis (`>=6.115.0`), HTTPX (`>=0.28.0`), `asyncio`
- **Container Stack:** Docker Compose (`postgres`, `api-1`, `api-2`, `worker`)

---

## Prerequisites & Quick Start

1. **Prerequisites:** Docker & Docker Compose v2.
2. **(Optional) Customize environment variables:** `.env.example` provides working defaults automatically; copy it to `.env` only if overriding defaults:
   - Linux/macOS: `cp .env.example .env`
   - Windows PowerShell: `Copy-Item .env.example .env`
3. **Start the full stack from a clean state:**
   ```bash
   docker compose up --build -d
   ```
   On startup, `api-1`, `api-2`, and `worker` acquire an advisory lock and idempotently apply SQL migrations `001`–`003` from [app/db/migrations/](app/db/migrations/).
4. **Verify health & migrations:**
   ```bash
   curl http://localhost:8001/health
   curl http://localhost:8002/health
   docker compose exec -T postgres psql -U ledger_user -d pos_ledger -c "SELECT version, applied_at FROM schema_migrations ORDER BY version;"
   ```

---

## Configuration & Environment Variables

| Variable | Default (`.env.example` / `Settings`) | Purpose |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql://ledger_user:ledger_pass@postgres:5432/pos_ledger` | PostgreSQL DSN used by API replicas and worker. |
| `REPLICA_ID` | `api-1` (overridden to `api-1` / `api-2` in Compose) | Replica identifier returned by `GET /health`. |
| `DEFAULT_OFFLINE_CARD_CAP_MINOR` | `5000` | Default per-card per-store offline redemption cap (minor units). |
| `DEFAULT_STORE_ESCROW_BUDGET_MINOR` | `50000` | Default store-level offline gift-card escrow budget (minor units). |
| `WORKER_BATCH_SIZE` | `100` | Max `PENDING` events claimed per `FOR UPDATE SKIP LOCKED` pass. |
| `WORKER_POLL_INTERVAL_MS` | `200` | Worker sleep interval (ms) when fewer than `WORKER_BATCH_SIZE` rows are claimed. |
| `ORPHAN_EXPIRY_HOURS` | `48` | Hours before unresolved `PENDING_PARENT` orphans expire to `EXPIRED_FOR_REVIEW`. |
| `BUSINESS_DAY_CUTOFF_HOUR` | `2` | UTC hour (`02:00`) separating logical business days. |
| `DB_POOL_MIN_SIZE` | `2` | Minimum Psycopg connection pool size per process. |
| `DB_POOL_MAX_SIZE` | `20` | Maximum Psycopg connection pool size per process. |

---

## API Endpoints Reference

| Method & Path | Description |
| :--- | :--- |
| `GET /health` | Liveness and replica ID check (`api-1` / `api-2`). |
| `POST /api/v1/events/batch` | Ingest up to `1,000` events; returns per-event `accepted` / `duplicate` / `rejected` acks. |
| `GET /api/v1/events/{event_id}` | Inspect `raw_events` status, posted `ledger_entry` lines, and `orphan_state`. |
| `GET /api/v1/reports/daily/{store_id}/{accounting_date}` | Read `daily_sales_summary` totals in integer minor units. |
| `POST /api/v1/stores/{store_id}/business-days/{accounting_date}/close` | Close a store's business day with `closed_snapshot_hash` and open the next day. |
| `PUT /api/v1/stores/{store_id}/escrow` | Configure a store's `escrow_budget_minor`. |
| `POST /api/v1/gift-cards` | Issue a new gift card or top up an `ACTIVE`/`DEPLETED` card. |
| `GET /api/v1/gift-cards/{card_id}` | Inspect gift card balance, offline cap, `overspend_total_minor`, and status. |
| `GET /api/v1/loyalty/{customer_id}` | Inspect PN-Counter CRDT `p_total`, `n_total`, `net_balance`, `available_balance`, and `op_count`. |
| `POST /api/v1/admin/snapshots` | Capture a verified read-model snapshot at the latest contiguous processed `raw_events.id`. |
| `POST /api/v1/admin/rebuild-read-models?use_snapshot=false` | Truncate and rebuild `daily_sales_summary` + loyalty read models (full or snapshot-accelerated) with SHA-256 verification. |

---

## Automated Tests

Run the full unit, property-based, database-constraint, and multi-replica integration suite inside the running Docker stack:

```bash
docker compose exec -T api-1 pytest -v --tb=short
```

**Verified Test Suite (`38 passed in 8.66s`):**
- `tests/test_schemas.py` (`17` passed): Strict integer minor-unit validation (rejecting `float`, `bool`, `Decimal`, string ints, naive datetimes, and total mismatches) including Hypothesis fuzzing.
- `tests/test_schema_db.py` (`7` passed): Migration idempotency/checksum checks, `raw_events` immutability, `DEFERRABLE` double-entry balance triggers, single-`OPEN`-day-per-store enforcement, closed-day insert rejection, gift-card constraints, and truncate/rebuild safety.
- `tests/test_ingestion_and_worker.py` (`6` passed): Same/cross-batch deduplication, simultaneous `api-1`/`api-2` uploads, partial batch rejection, out-of-order `void`/`return` parking and resolution, double-void/over-return prevention, and deterministic `process_pending_batch()`.
- `tests/test_day_close_giftcards_rebuild.py` (`5` passed): `02:00` day close + late adjustments, automatic `02:00` rollover + late orphan resolution + 48h expiry, concurrent online gift-card contention, multi-store offline escrow bounds + `GIFTCARD_OVERSPEND_LOSS`, and SHA-256 read-model rebuilds.
- `tests/test_loyalty_and_snapshots.py` (`3` passed): Hypothesis CRDT commutativity/idempotency across random permutations + duplicates, burn-before-earn + late loyalty tagging, and snapshot-accelerated vs. full rebuild SHA-256 equivalence across an in-flight orphan gap.

---

## Simulation & Invariant Harness

The strictly isolated `harness/` package simulates multi-store terminal fleets, 6-hour offline reconnect storms, dual-replica duplicate uploads, mid-run day closures, and verifies 7 financial/distributed invariants against an independent ground-truth oracle.

**Run inside the Docker Compose stack (recommended):**
```bash
# Quick smoke preset (10 stores, 80 terminals, 1,500 unique events)
docker compose exec -T api-1 python -m harness.run_harness --preset quick --api-urls http://api-1:8000 http://api-2:8000 --dsn postgresql://ledger_user:ledger_pass@postgres:5432/pos_ledger

# Full fleet preset (300 stores, 2,400 terminals, 15,000 unique events)
docker compose exec -T api-1 python -m harness.run_harness --preset full --stores 300 --terminals 2400 --events 15000 --api-urls http://api-1:8000 http://api-2:8000 --dsn postgresql://ledger_user:ledger_pass@postgres:5432/pos_ledger
```
*(If running directly from a host Python 3.11+ environment with `requirements.txt` installed, omit `--api-urls` and `--dsn` to target `localhost:8001`, `localhost:8002`, and `localhost:5432`.)*

### Verified Full-Scale Benchmark (`--preset full`: 300 Stores / 2,400 Terminals)

| Metric | Observed Result |
| :--- | :--- |
| **Fleet Scale** | `300` stores / `2,400` terminals |
| **Unique / Total Submissions** | `15,000` unique / `16,443` submitted (`130` batches, `7` dual-replica) |
| **Acks (accepted / duplicate / rejected)** | `15,000` / `1,443` / `0` (`0` HTTP 5xx errors) |
| **Stage-1 Ingestion Throughput** | **`13,989.2 events/sec`** (`1.18s`) |
| **End-to-End Throughput (incl. worker drain + 300 day closes)** | **`370.0 events/sec`** (`40.54s`) |
| **Batch HTTP Latency (`p50` / `p95` / `p99`)** | **`200.7 ms`** / **`497.2 ms`** / **`767.2 ms`** |

**Post-Run Invariant Checks (`7/7 PASSED`):**
1. **Exactly-once financial effects:** `raw_events=15000/15000, dup_raw=0, dup_ledger=0, missing_ledger=0, spurious_ledger=0`
2. **Double-entry accounting balance:** `entries_lt_2_lines=0, unbalanced_entries=0, global_debits=77854985, global_credits=77854985`
3. **Closed-day immutability:** `closed_days_checked=300, day1_closed=300/300, snapshot_mismatches=0, post_close_entries=0`
4. **Orphan resolution integrity:** `stuck_orphans_with_processed_parent=0, permanent_orphans_count=12, unexpected_processed_perm=0`
5. **Provable gift-card overspend bounds:** `neg_cards=0, escrow_breaches=0, cap_breaches=0, card_bound_violations=0, overspend_loss=236000 <= max_escrow_budget=15000000`
6. **CRDT loyalty convergence:** `customers_verified=300, mismatches=0`
7. **Deterministic SHA-256 read-model rebuild:** `full_matched=True, snap_matched=True` (identical `daily_summary_hash` and `loyalty_hash`)

---

## Known Limitations & Future Improvements

- **Per-Store Local Timezones:** Currently the `02:00` cutoff operates in UTC (`BUSINESS_DAY_CUTOFF_HOUR=2`). Adding a `stores` metadata table with IANA timezone names (e.g., `America/Chicago`) would enable local `02:00` cutoffs per store.
- **Scheduled Day-Close Sweep:** Idle stores with zero post-`02:00` events rely on explicit `POST .../close` (automatic rollover triggers on the next event past `cutoff_at`). Adding a lightweight periodic scheduler inside the worker loop would close idle stores automatically at `02:00`.
- **Horizontal Worker Scaling & Partitioning:** Scaling `worker` beyond 1 replica is already safe due to `FOR UPDATE SKIP LOCKED` and `pg_advisory_xact_lock`, and range-partitioning `raw_events` and `ledger_lines` by `accounting_date` would keep indexes compact over multi-year retention.
- **Multi-Currency FX Ledger:** Child events currently enforce matching currency with their parent `sale`; cross-currency reporting would require FX rate snapshots and currency-conversion clearing accounts.
