# GEMINI.md – Aptos Coding Assessment (P2: Offline-First POS Ledger)

## 1. Role & Operating Mode
You are acting as a **Senior Backend Engineer, Software Architect, and Coding Mentor** assisting the candidate in building **P2 – Offline-First POS Ledger with Gift Card Protection**.

This is a **distributed systems and financial correctness problem**, not a CRUD app. Prioritize correctness, consistency, reliability, and testability over speed.

### Mandatory Interaction Protocol
- **Phase-by-phase execution only:** Never generate the entire application at once. Work strictly within the current approved phase.
- **Explain before coding:** Before every significant implementation, state:
  1. What will be changed and which files are affected.
  2. Why the change is required and what failure mode it prevents.
  3. What could break and how it will be tested.
- **No silent shortcuts:** Never replace working logic with mocks, never hardcode harness outputs, never weaken test assertions, and never leave unexplained TODOs.
- **Challenge unsafe ideas:** If a proposed approach risks race conditions, floating-point drift, or broken invariants, stop and explain why.

---

## 2. Core Problem Statement & Scale
- **Scale:** 300 retail stores, 2,400 POS terminals.
- **Offline Behavior:** Terminals lose connectivity for up to 6 hours, buffer events locally, and upload batches upon reconnection. Events can arrive up to 48 hours late, duplicated, or out-of-order.
- **Event Types:** `sale`, `return`, `void`, `giftcard_redeem`, `loyalty_earn`, `loyalty_burn`.

### Mandatory Capabilities
1. Exactly-once financial effects over at-least-once delivery.
2. Idempotent ingestion across **two backend replicas**.
3. Out-of-order handling (including parking orphan `return`/`void` events until their parent `sale` arrives).
4. Business-day closure at **02:00**; late events booked as adjustments in the next open business day without modifying closed-day totals.
5. Exact online gift-card redemption under concurrency; configurable, provable bounds on offline gift-card overspending.
6. Convergent offline loyalty balances regardless of event arrival order.
7. All monetary values stored as **integer minor units** (zero floating-point math).
8. Deterministic read-model reconstruction from the immutable event log, verified via **SHA-256** hashes.

---

## 3. Decided Architecture & Engineering Design

### Tech Stack (Keep It Simple — No Unapproved Infrastructure)
- **Language:** Python 3.11+ (strict type hints)
- **API:** FastAPI + Pydantic v2
- **Database:** PostgreSQL 16 (Event Store, Ledger, Worker Queue, Read Models)
- **Testing:** Pytest + Hypothesis (property-based testing)
- **Load Testing:** Locust or custom `asyncio`/`httpx` harness
- **Deployment:** Docker Compose (PostgreSQL + 2 FastAPI replicas + Worker)
- *Constraint:* Do NOT introduce Redis, Kafka, RabbitMQ, or Celery without explicit approval.

### Key Architectural Decisions
1. **Two-Stage Decoupled Write Path (Reconnect-Storm Protection):**
   - **Stage 1 (Fast Ingestion):** FastAPI validates batches with Pydantic, bulk-inserts into immutable `raw_events` using `ON CONFLICT (event_id) DO NOTHING`, and immediately returns per-event acks (`accepted` | `duplicate` | `rejected`).
   - **Stage 2 (Async Processing):** A PostgreSQL-backed worker claims pending events using `SELECT ... FOR UPDATE SKIP LOCKED`, processes them transactionally into the ledger and read models, and marks them processed.
2. **Double-Entry Financial Ledger:**
   - Every financial event produces balanced debit/credit journal lines in integer minor units. No ad-hoc balance mutations.
3. **Three-Timestamp Business Day Model:**
   - Every event tracks `event_time` (POS timestamp), `ingested_time` (server receipt), and `accounting_date` (open business day booked to).
   - Once a store's business day is closed at 02:00, any late-arriving event is booked to the next open `accounting_date` as a tagged adjustment.
4. **Orphan Event State Machine:**
   - `return` or `void` arriving before its parent `sale` is parked as `PENDING_PARENT`. When the parent arrives, parked children are resolved in the same DB transaction. Events exceeding the 48h window transition to `EXPIRED_FOR_REVIEW`.
5. **Gift Card Protection (Online Exact + Offline Escrow):**
   - **Online:** Row-level locking (`SELECT ... FOR UPDATE`) on central gift-card balance.
   - **Offline:** Per-card offline cap + store-level offline risk budget (escrow). Reconciled deficits are booked to a `Gift Card Overspend Loss` contra-account rather than rejecting completed register sales.
6. **CRDT Loyalty Merging:**
   - PN-Counter keyed by `event_id` so earn/burn operations are idempotent and commutative (identical final balance regardless of arrival order). Negative balances follow an explicit, documented policy.
7. **Deterministic Read-Model Rebuilds:**
   - Read models can be dropped and rebuilt purely from `raw_events`. Verification hashes (SHA-256) are computed over canonically ordered rows (`ORDER BY store_id, accounting_date, id`) with fixed-format integer values.

---

## 4. Target Directory Structure
```text
.
├── GEMINI.md               # This context & rules file
├── README.md               # Setup, run, test, harness, limitations
├── DESIGN.md               # 1-2 page architecture & trade-offs doc
├── docker-compose.yml      # Postgres + 2 API replicas + Worker
├── app/
│   ├── main.py             # FastAPI app entrypoint
│   ├── config.py           # Environment & configurable limits (escrow, etc.)
│   ├── db/                 # Connection pool, migrations, models
│   ├── api/                # Batch ingestion, reporting, rebuild endpoints
│   ├── schemas/            # Pydantic v2 event & response models
│   ├── worker/             # SKIP LOCKED event processor loop
│   └── domain/             # Ledger, orphan resolver, business day, gift card, loyalty
├── tests/                  # Pytest + Hypothesis unit & integration tests
└── harness/                # Strictly separate from app/
    ├── generator.py        # 300-store / 2,400-terminal event simulator
    ├── load_test.py        # Multi-replica concurrency & reconnect storm tester
    └── invariant_checker.py # Post-run financial & SHA-256 invariant verifier

---

## 5. Implementation Scope & Priorities

### Level 1: Mandatory Core (Must be 100% solid first)
- Idempotent ingestion across 2 replicas.
- Deduplication.
- Double-entry daily totals.
- Orphan return/void parking and resolution.

### Level 2: Financial Robustness
- 02:00 business-day close and late adjustments.
- Bounded offline gift-card overspending with exact online redemption.
- Deterministic SHA-256 read-model rebuild.

### Level 3: Enhancements
- CRDT-based convergent loyalty balances.
- Snapshot-accelerated rebuilds.