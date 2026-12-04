-- 001_initial_schema.sql
-- Phase 1: Core event log, double-entry ledger, orphan state machine,
-- business-day cutoff protection, gift-card online/offline escrow,
-- CRDT loyalty counters, and deterministic read models.

-- 1. Raw Event Store & Stage-2 Worker Queue
CREATE TABLE IF NOT EXISTS raw_events (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    event_type TEXT NOT NULL CHECK (
        event_type IN (
            'sale',
            'return',
            'void',
            'giftcard_redeem',
            'loyalty_earn',
            'loyalty_burn'
        )
    ),
    store_id TEXT NOT NULL CHECK (char_length(trim(store_id)) > 0),
    terminal_id TEXT NOT NULL CHECK (char_length(trim(terminal_id)) > 0),
    parent_event_id UUID NULL,
    currency CHAR(3) NOT NULL DEFAULT 'USD' CHECK (currency ~ '^[A-Z]{3}$'),
    is_offline BOOLEAN NOT NULL DEFAULT FALSE,
    event_time TIMESTAMPTZ NOT NULL,
    ingested_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    accounting_date DATE NULL,
    is_late_adjustment BOOLEAN NOT NULL DEFAULT FALSE,
    processing_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (
        processing_status IN (
            'PENDING',
            'PROCESSED',
            'PARKED_ORPHAN',
            'EXPIRED_FOR_REVIEW',
            'FAILED'
        )
    ),
    processed_at TIMESTAMPTZ NULL,
    error_reason TEXT NULL,
    payload JSONB NOT NULL,
    CHECK (parent_event_id IS NULL OR parent_event_id <> event_id)
);

CREATE INDEX IF NOT EXISTS idx_raw_events_pending
    ON raw_events (ingested_time, id)
    WHERE processing_status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_raw_events_store_time
    ON raw_events (store_id, event_time);

CREATE INDEX IF NOT EXISTS idx_raw_events_parent
    ON raw_events (parent_event_id)
    WHERE parent_event_id IS NOT NULL;

CREATE OR REPLACE FUNCTION prevent_raw_events_mutation()
RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'raw_events is append-only; DELETE is forbidden';
    END IF;

    IF NEW.id IS DISTINCT FROM OLD.id
        OR NEW.event_id IS DISTINCT FROM OLD.event_id
        OR NEW.event_type IS DISTINCT FROM OLD.event_type
        OR NEW.store_id IS DISTINCT FROM OLD.store_id
        OR NEW.terminal_id IS DISTINCT FROM OLD.terminal_id
        OR NEW.parent_event_id IS DISTINCT FROM OLD.parent_event_id
        OR NEW.currency IS DISTINCT FROM OLD.currency
        OR NEW.is_offline IS DISTINCT FROM OLD.is_offline
        OR NEW.event_time IS DISTINCT FROM OLD.event_time
        OR NEW.ingested_time IS DISTINCT FROM OLD.ingested_time
        OR NEW.payload IS DISTINCT FROM OLD.payload
    THEN
        RAISE EXCEPTION 'Immutable columns on raw_events cannot be modified';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_raw_events_immutable ON raw_events;
CREATE TRIGGER trg_raw_events_immutable
    BEFORE UPDATE OR DELETE ON raw_events
    FOR EACH ROW
    EXECUTE FUNCTION prevent_raw_events_mutation();


-- 2. Business Days (02:00 Cutoff & Closed-Day Protection)
CREATE TABLE IF NOT EXISTS business_days (
    id BIGSERIAL PRIMARY KEY,
    store_id TEXT NOT NULL CHECK (char_length(trim(store_id)) > 0),
    accounting_date DATE NOT NULL,
    status TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'CLOSED')),
    cutoff_at TIMESTAMPTZ NOT NULL,
    closed_at TIMESTAMPTZ NULL,
    closed_snapshot_hash CHAR(64) NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (store_id, accounting_date),
    CHECK (
        (status = 'CLOSED' AND closed_at IS NOT NULL)
        OR (status = 'OPEN' AND closed_at IS NULL)
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_business_days_one_open_per_store
    ON business_days (store_id)
    WHERE status = 'OPEN';

CREATE INDEX IF NOT EXISTS idx_business_days_lookup
    ON business_days (store_id, accounting_date, status);

CREATE OR REPLACE FUNCTION prevent_business_day_reopen()
RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'business_days rows cannot be deleted';
    END IF;

    IF OLD.status = 'CLOSED' THEN
        RAISE EXCEPTION 'Closed business_day (store_id=%, accounting_date=%) is immutable',
            OLD.store_id, OLD.accounting_date;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_business_days_immutable_closed ON business_days;
CREATE TRIGGER trg_business_days_immutable_closed
    BEFORE UPDATE OR DELETE ON business_days
    FOR EACH ROW
    EXECUTE FUNCTION prevent_business_day_reopen();


-- 3. Double-Entry Financial Ledger
CREATE TABLE IF NOT EXISTS ledger_entries (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE REFERENCES raw_events(event_id),
    store_id TEXT NOT NULL CHECK (char_length(trim(store_id)) > 0),
    accounting_date DATE NOT NULL,
    event_type TEXT NOT NULL CHECK (
        event_type IN ('sale', 'return', 'void', 'giftcard_redeem')
    ),
    is_adjustment BOOLEAN NOT NULL DEFAULT FALSE,
    currency CHAR(3) NOT NULL DEFAULT 'USD' CHECK (currency ~ '^[A-Z]{3}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_store_date
    ON ledger_entries (store_id, accounting_date, id);

CREATE TABLE IF NOT EXISTS ledger_lines (
    id BIGSERIAL PRIMARY KEY,
    entry_id BIGINT NOT NULL REFERENCES ledger_entries(id) ON DELETE RESTRICT,
    account_code TEXT NOT NULL CHECK (
        account_code IN (
            'CASH_CLEARING',
            'SALES_REVENUE',
            'TAX_PAYABLE',
            'RETURNS_CONTRA',
            'GIFTCARD_LIABILITY',
            'GIFTCARD_OVERSPEND_LOSS',
            'GIFTCARD_CLEARING'
        )
    ),
    debit_minor BIGINT NOT NULL DEFAULT 0 CHECK (debit_minor >= 0),
    credit_minor BIGINT NOT NULL DEFAULT 0 CHECK (credit_minor >= 0),
    CHECK (
        (debit_minor > 0 AND credit_minor = 0)
        OR (credit_minor > 0 AND debit_minor = 0)
    )
);

CREATE INDEX IF NOT EXISTS idx_ledger_lines_entry_id
    ON ledger_lines (entry_id);

CREATE OR REPLACE FUNCTION enforce_ledger_open_business_day()
RETURNS TRIGGER AS $$
DECLARE
    day_status TEXT;
BEGIN
    SELECT status INTO day_status
    FROM business_days
    WHERE store_id = NEW.store_id
      AND accounting_date = NEW.accounting_date;

    IF day_status IS NULL THEN
        RAISE EXCEPTION 'No business_day row exists for store_id=% accounting_date=%',
            NEW.store_id, NEW.accounting_date;
    END IF;

    IF day_status <> 'OPEN' THEN
        RAISE EXCEPTION 'Cannot post ledger_entry to CLOSED business_day (store_id=%, accounting_date=%)',
            NEW.store_id, NEW.accounting_date;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_ledger_entries_open_day ON ledger_entries;
CREATE TRIGGER trg_ledger_entries_open_day
    BEFORE INSERT ON ledger_entries
    FOR EACH ROW
    EXECUTE FUNCTION enforce_ledger_open_business_day();

CREATE OR REPLACE FUNCTION prevent_ledger_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION '% is append-only; % is forbidden', TG_TABLE_NAME, TG_OP;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_ledger_entries_append_only ON ledger_entries;
CREATE TRIGGER trg_ledger_entries_append_only
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW
    EXECUTE FUNCTION prevent_ledger_mutation();

DROP TRIGGER IF EXISTS trg_ledger_lines_append_only ON ledger_lines;
CREATE TRIGGER trg_ledger_lines_append_only
    BEFORE UPDATE OR DELETE ON ledger_lines
    FOR EACH ROW
    EXECUTE FUNCTION prevent_ledger_mutation();

CREATE OR REPLACE FUNCTION verify_ledger_entry_balanced()
RETURNS TRIGGER AS $$
DECLARE
    target_entry_id BIGINT;
    line_count INTEGER;
    total_debit BIGINT;
    total_credit BIGINT;
BEGIN
    IF TG_TABLE_NAME = 'ledger_entries' THEN
        target_entry_id := NEW.id;
    ELSE
        target_entry_id := COALESCE(NEW.entry_id, OLD.entry_id);
    END IF;

    SELECT
        COUNT(*),
        COALESCE(SUM(debit_minor), 0),
        COALESCE(SUM(credit_minor), 0)
    INTO line_count, total_debit, total_credit
    FROM ledger_lines
    WHERE entry_id = target_entry_id;

    IF line_count < 2 THEN
        RAISE EXCEPTION 'ledger_entry % must have at least 2 lines (found %)',
            target_entry_id, line_count;
    END IF;

    IF total_debit <> total_credit THEN
        RAISE EXCEPTION 'ledger_entry % is unbalanced: debit_minor=% credit_minor=%',
            target_entry_id, total_debit, total_credit;
    END IF;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_ledger_entries_balanced ON ledger_entries;
CREATE CONSTRAINT TRIGGER trg_ledger_entries_balanced
    AFTER INSERT ON ledger_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION verify_ledger_entry_balanced();

DROP TRIGGER IF EXISTS trg_ledger_lines_balanced ON ledger_lines;
CREATE CONSTRAINT TRIGGER trg_ledger_lines_balanced
    AFTER INSERT OR UPDATE OR DELETE ON ledger_lines
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION verify_ledger_entry_balanced();


-- 4. Orphan Event State Machine (Out-of-Order return / void)
CREATE TABLE IF NOT EXISTS orphan_events (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE REFERENCES raw_events(event_id),
    parent_event_id UUID NOT NULL,
    event_type TEXT NOT NULL CHECK (event_type IN ('return', 'void')),
    store_id TEXT NOT NULL CHECK (char_length(trim(store_id)) > 0),
    status TEXT NOT NULL DEFAULT 'PENDING_PARENT' CHECK (
        status IN ('PENDING_PARENT', 'RESOLVED', 'EXPIRED_FOR_REVIEW')
    ),
    event_time TIMESTAMPTZ NOT NULL,
    ingested_time TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ NULL,
    resolved_by_event_id UUID NULL REFERENCES raw_events(event_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (parent_event_id <> event_id),
    CHECK (
        (status = 'RESOLVED' AND resolved_at IS NOT NULL AND resolved_by_event_id IS NOT NULL)
        OR (status <> 'RESOLVED')
    )
);

CREATE INDEX IF NOT EXISTS idx_orphan_events_pending_parent
    ON orphan_events (parent_event_id)
    WHERE status = 'PENDING_PARENT';

CREATE INDEX IF NOT EXISTS idx_orphan_events_expiry
    ON orphan_events (expires_at)
    WHERE status = 'PENDING_PARENT';


-- 5. Gift Cards & Bounded Offline Escrow Protection
CREATE TABLE IF NOT EXISTS gift_cards (
    card_id TEXT PRIMARY KEY CHECK (char_length(trim(card_id)) > 0),
    balance_minor BIGINT NOT NULL CHECK (balance_minor >= 0),
    offline_cap_minor BIGINT NOT NULL CHECK (offline_cap_minor >= 0),
    overspend_total_minor BIGINT NOT NULL DEFAULT 0 CHECK (overspend_total_minor >= 0),
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (
        status IN ('ACTIVE', 'FROZEN', 'DEPLETED')
    ),
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS store_gift_card_escrow (
    store_id TEXT PRIMARY KEY CHECK (char_length(trim(store_id)) > 0),
    escrow_budget_minor BIGINT NOT NULL CHECK (escrow_budget_minor >= 0),
    escrow_used_minor BIGINT NOT NULL DEFAULT 0 CHECK (escrow_used_minor >= 0),
    overspend_loss_minor BIGINT NOT NULL DEFAULT 0 CHECK (overspend_loss_minor >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS store_card_offline_usage (
    store_id TEXT NOT NULL CHECK (char_length(trim(store_id)) > 0),
    card_id TEXT NOT NULL CHECK (char_length(trim(card_id)) > 0),
    offline_spent_minor BIGINT NOT NULL DEFAULT 0 CHECK (offline_spent_minor >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, card_id)
);


-- 6. Loyalty PN-Counter CRDT (Truncatable & Deterministically Rebuildable from raw_events)
CREATE TABLE IF NOT EXISTS loyalty_crdt_ops (
    event_id UUID PRIMARY KEY REFERENCES raw_events(event_id),
    customer_id TEXT NOT NULL CHECK (char_length(trim(customer_id)) > 0),
    op_type TEXT NOT NULL CHECK (op_type IN ('EARN', 'BURN')),
    points BIGINT NOT NULL CHECK (points > 0),
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_loyalty_crdt_ops_customer
    ON loyalty_crdt_ops (customer_id, event_id);

CREATE TABLE IF NOT EXISTS loyalty_accounts (
    customer_id TEXT PRIMARY KEY CHECK (char_length(trim(customer_id)) > 0),
    p_total BIGINT NOT NULL DEFAULT 0 CHECK (p_total >= 0),
    n_total BIGINT NOT NULL DEFAULT 0 CHECK (n_total >= 0),
    net_balance BIGINT GENERATED ALWAYS AS (p_total - n_total) STORED,
    available_balance BIGINT GENERATED ALWAYS AS (GREATEST(0, p_total - n_total)) STORED,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 7. Deterministic Read Model (Truncatable & Deterministically Rebuildable from raw_events)
CREATE TABLE IF NOT EXISTS daily_sales_summary (
    id BIGSERIAL NOT NULL,
    store_id TEXT NOT NULL CHECK (char_length(trim(store_id)) > 0),
    accounting_date DATE NOT NULL,
    currency CHAR(3) NOT NULL DEFAULT 'USD' CHECK (currency ~ '^[A-Z]{3}$'),
    gross_sales_minor BIGINT NOT NULL DEFAULT 0,
    returns_minor BIGINT NOT NULL DEFAULT 0,
    voids_minor BIGINT NOT NULL DEFAULT 0,
    net_sales_minor BIGINT GENERATED ALWAYS AS (
        gross_sales_minor - returns_minor - voids_minor
    ) STORED,
    tax_minor BIGINT NOT NULL DEFAULT 0,
    giftcard_redeemed_minor BIGINT NOT NULL DEFAULT 0,
    giftcard_overspend_loss_minor BIGINT NOT NULL DEFAULT 0,
    late_adjustments_net_minor BIGINT NOT NULL DEFAULT 0,
    event_count BIGINT NOT NULL DEFAULT 0 CHECK (event_count >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, accounting_date)
);

CREATE INDEX IF NOT EXISTS idx_daily_sales_summary_hash_order
    ON daily_sales_summary (store_id, accounting_date, id);
