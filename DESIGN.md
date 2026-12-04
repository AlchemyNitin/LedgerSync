# Engineering Design — Offline-First POS Ledger (`DESIGN.md`)

## 1. System Overview & Component Architecture

This system implements an offline-first, double-entry POS ledger designed for **300 retail stores and 2,400 POS terminals** experiencing up to 6-hour connectivity outages, reconnect upload storms, out-of-order arrivals (up to 48 hours late), and duplicate deliveries across two stateless FastAPI replicas.

```mermaid
flowchart LR
    POS["300 Stores / 2,400 POS Terminals<br/>(6h Offline Buffers + Retries)"] -->|"POST /api/v1/events/batch"| API1["FastAPI Replica api-1 (:8001)"]
    POS -->|"POST /api/v1/events/batch"| API2["FastAPI Replica api-2 (:8002)"]

    API1 -->|"unnest() ON CONFLICT DO NOTHING"| RAW["PostgreSQL 17: raw_events<br/>(Immutable Log & Work Queue)"]
    API2 -->|"unnest() ON CONFLICT DO NOTHING"| RAW

    RAW -->|"FOR UPDATE SKIP LOCKED + SAVEPOINT"| WRK["Async Worker (app.worker.processor)"]

    WRK --> BD["Business Day Processor<br/>(02:00 Cutoff + Late Adjustments)"]
    WRK --> LED["Double-Entry Ledger<br/>(ledger_entries + ledger_lines)"]
    WRK --> ORP["Orphan State Machine<br/>(orphan_events)"]
    WRK --> GC["Gift Card Engine<br/>(Online Lock + Offline Escrow)"]
    WRK --> LOY["CRDT Loyalty Engine<br/>(PN-Counter)"]

    LED --> RM["Read Models & Snapshots<br/>(daily_sales_summary, loyalty_accounts,<br/>read_model_snapshots)"]
    LOY --> RM
```

---

## 2. Data Model & Database-Enforced Invariants

All monetary values are stored strictly as **64-bit integer minor units (`BIGINT`)**—zero `float` or `DECIMAL` arithmetic exists in ingestion, ledger posting, or read-model aggregation. Pydantic v2 enforces exact integers via `_require_exact_int` (`app/schemas/events.py`), rejecting `float`, `bool`, `Decimal`, and numeric strings at the API boundary.

| Table | Role | Key Constraints & Triggers |
| :--- | :--- | :--- |
| `schema_migrations` | Tracks applied SQL migrations | `version` PK + SHA-256 `checksum` drift detection under `pg_advisory_lock`. |
| `raw_events` | Immutable event store & Stage-2 work queue | `UNIQUE (event_id)`, partial index on `processing_status = 'PENDING'`, trigger `prevent_raw_events_mutation()` blocks `DELETE` and edits to immutable payload/timestamp fields. |
| `business_days` | Per-store `OPEN` / `CLOSED` day state (02:00 UTC cutoff) | `UNIQUE (store_id, accounting_date)`, partial unique index `uq_business_days_one_open_per_store` (`<= 1` `OPEN` day per store), trigger `prevent_business_day_reopen()` seals `CLOSED` days. |
| `ledger_entries` & `ledger_lines` | Append-only double-entry journal | `UNIQUE (event_id)` on `ledger_entries`, `BEFORE INSERT` trigger `enforce_ledger_open_business_day()` blocks posting to `CLOSED` days, append-only triggers forbid `UPDATE`/`DELETE`, and `DEFERRABLE INITIALLY DEFERRED` triggers (`verify_ledger_entry_balanced()`) enforce `line_count >= 2` and `SUM(debit_minor) == SUM(credit_minor)` on `COMMIT`. |
| `orphan_events` | Out-of-order `return` / `void` state machine | `status IN ('PENDING_PARENT', 'RESOLVED', 'EXPIRED_FOR_REVIEW', 'REJECTED')`, partial indexes on `parent_event_id` and `expires_at`. |
| `gift_cards`, `store_gift_card_escrow`, `store_card_offline_usage` | Online central balance + bounded offline store escrow | `balance_minor >= 0`, `escrow_used_minor >= 0`, `offline_spent_minor >= 0`, `PRIMARY KEY (store_id, card_id)` on per-store card usage. |
| `loyalty_crdt_ops` & `loyalty_accounts` | PN-Counter CRDT state | `event_id` PK on `loyalty_crdt_ops`; `net_balance` (`p_total - n_total`) and `available_balance` (`GREATEST(0, p_total - n_total)`) as PostgreSQL `GENERATED ALWAYS` columns. |
| `daily_sales_summary` & `read_model_snapshots` | Deterministic read models & checkpoints | Truncatable and rebuildable from `raw_events` + `ledger_lines`; verified via canonical `ORDER BY` SHA-256 digests. |

---

## 3. Consistency & Concurrency Model

1. **Two-Stage Decoupled Write Path (Reconnect-Storm Protection):**
   - **Stage 1 (Fast Ingestion):** `POST /api/v1/events/batch` validates each event independently (isolating malformed items as `rejected` without dropping valid neighbors), deduplicates intra-batch `event_id`s, sorts unique events by `str(event_id)` to ensure deterministic B-tree lock acquisition across `api-1` and `api-2`, and performs a single-round-trip `unnest(...)` `INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING event_id`.
   - **Stage 2 (Async Worker):** `app/worker/processor.py` claims batches via `SELECT ... FROM raw_events WHERE processing_status = 'PENDING' ORDER BY ingested_time, id FOR UPDATE SKIP LOCKED LIMIT :batch_size` and executes each event inside a PostgreSQL `SAVEPOINT` (`with conn.transaction():`). Domain invariant failures roll back only that event's savepoint and mark it `FAILED`, preventing poison-pill stalls.

2. **Lost-Wakeup Prevention for Out-of-Order Orphans:**
   - When Worker A processes an out-of-order `return`/`void` concurrently with Worker B processing the parent `sale`, both acquire `pg_advisory_xact_lock(hashtextextended(parent_sale_uuid::text, 0))` (`app/domain/orphans.py`). This serializes parent arrival and child parking per sale UUID with zero deadlocks, guaranteeing either the child sees the committed parent `sale` or the parent sees and immediately resolves the committed `PENDING_PARENT` orphan in `ORDER BY event_time, ingested_time, id`.

3. **Gift Card Protection & Provable Offline Overspend Bound:**
   - **Online (`is_offline = False`):** Locks `gift_cards` with `SELECT ... FOR UPDATE`, rejecting (`FAILED`) if inactive or `balance_minor < amount_minor`.
   - **Offline (`is_offline = True`):** Acquires row locks in strict canonical order — `store_gift_card_escrow` $\rightarrow$ `gift_cards` $\rightarrow$ `store_card_offline_usage` — eliminating AB-BA deadlocks across concurrent stores. Enforces both per-card-per-store cap (`offline_spent_minor + amount_minor <= offline_cap_minor`) and store risk budget (`escrow_used_minor + amount_minor <= escrow_budget_minor`). Any reconciled deficit against central `balance_minor` is absorbed into `GIFTCARD_OVERSPEND_LOSS` (`DEBIT GIFTCARD_LIABILITY` for covered + `DEBIT GIFTCARD_OVERSPEND_LOSS` for deficit, `CREDIT GIFTCARD_CLEARING` for total).
   - **Provable Bound:** Across $|S|$ stores with per-store escrow budgets $E_s$ and per-card offline cap $C_c$ on initial balance $B_c$, total system overspend is strictly bounded by $\sum_{s \in S} E_s$ and per-card overspend by $\max\left(0,\; \min\left(|S| \cdot C_c,\; \sum_{s \in S} E_s\right) - B_c\right)$.

4. **Commutative CRDT Loyalty Merging:**
   - `loyalty_crdt_ops` enforces idempotency via `ON CONFLICT (event_id) DO NOTHING`. `p_total` (`EARN`) and `n_total` (`BURN`) accumulate independently without mid-stream clamping, so `net_balance` and `available_balance` converge identically regardless of arrival order or duplicate deliveries.

---

## 4. Failure Modes & Recovery Strategies

| Failure Mode | Mitigation & Recovery |
| :--- | :--- |
| **Reconnect Storm / Replica Contention** | Lock-free Stage-1 `unnest` bulk insert sorted by `event_id` decouples HTTP acks (`13,989 events/sec` observed) from Stage-2 processing. |
| **Duplicate Delivery (Same/Cross-Batch / Dual-Replica)** | `UNIQUE (event_id)` + intra-batch `seen_in_batch` tracking + `ON CONFLICT DO NOTHING`; `ledger_entries.UNIQUE(event_id)` and `loyalty_crdt_ops.PK(event_id)` guarantee at-most-once side effects. |
| **Worker Crash Mid-Batch** | Uncommitted transactions roll back automatically in PostgreSQL; claimed `PENDING` rows remain `PENDING` and drain cleanly on restart (`FOR UPDATE SKIP LOCKED`). |
| **Missing Parent Sale (>48h)** | Parked in `orphan_events` (`PENDING_PARENT`); `expire_stale_orphans()` sweeps expired rows to `EXPIRED_FOR_REVIEW` after 48 hours. |
| **Late Events After 02:00 Close** | `resolve_open_business_day()` routes events whose logical business date precedes the open day onto the currently `OPEN` day with `is_late_adjustment = True`; DB triggers block writes to `CLOSED` days and preserve `closed_snapshot_hash`. |
| **Read-Model Drift / Corruption** | `POST /api/v1/admin/rebuild-read-models` truncates `daily_sales_summary`, `loyalty_crdt_ops`, and `loyalty_accounts` and deterministically replays `raw_events` + `ledger_lines` (or restores from the latest contiguous-cutoff `read_model_snapshots` checkpoint with `use_snapshot=true`), verifying exact SHA-256 equality. |

---

## 5. Explicit Assumptions & Trade-Offs

- **PostgreSQL `SKIP LOCKED` + `ConnectionPool` over Kafka/Redis/Celery:** Keeping ingestion, work queue, ledger, and read models in a single PostgreSQL 17 ACID boundary eliminates distributed dual-write failure modes and operational overhead while meeting throughput targets.
- **Contra-Account Absorption for Offline Gift Cards:** Completed offline register sales are reconciled against central balances and booked to `GIFTCARD_OVERSPEND_LOSS` rather than rejected after the customer has left the counter; only cap/escrow-violating events fail.
- **Negative `net_balance` vs. 0-Floored `available_balance`:** Permitting temporary negative `net_balance` when an offline `BURN` precedes an `EARN` preserves strict PN-Counter commutativity, while `available_balance = GREATEST(0, p_total - n_total)` prevents negative redeemable point displays.
- **UTC `02:00` Cutoff & Single Currency per Store/Chain:** Business-day cutoffs currently use UTC (`BUSINESS_DAY_CUTOFF_HOUR=2`), and child `return`/`void` events must match their parent `sale`'s ISO 4217 currency.
