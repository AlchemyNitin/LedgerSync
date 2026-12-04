from __future__ import annotations

from datetime import date, datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class EventAck(BaseModel):
    model_config = ConfigDict(frozen=True)

    index: int
    event_id: str | None = None
    status: Literal["accepted", "duplicate", "rejected"]
    error: str | None = None


class BatchIngestResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    accepted: int
    duplicate: int
    rejected: int
    results: list[EventAck]


class DailySalesReportResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    store_id: str
    accounting_date: date
    currency: str
    gross_sales_minor: int
    returns_minor: int
    voids_minor: int
    net_sales_minor: int
    tax_minor: int
    giftcard_redeemed_minor: int
    giftcard_overspend_loss_minor: int
    late_adjustments_net_minor: int
    event_count: int
    updated_at: datetime


class LedgerLineDetail(BaseModel):
    model_config = ConfigDict(frozen=True)

    account_code: str
    debit_minor: int
    credit_minor: int


class LedgerEntryDetail(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: int
    store_id: str
    accounting_date: date
    event_type: str
    is_adjustment: bool
    currency: str
    created_at: datetime
    lines: list[LedgerLineDetail]


class OrphanDetail(BaseModel):
    model_config = ConfigDict(frozen=True)

    parent_event_id: UUID
    status: str
    expires_at: datetime
    resolved_at: datetime | None = None
    resolved_by_event_id: UUID | None = None


class EventDetailResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: UUID
    event_type: str
    store_id: str
    terminal_id: str
    parent_event_id: UUID | None = None
    currency: str
    is_offline: bool
    event_time: datetime
    ingested_time: datetime
    accounting_date: date | None = None
    is_late_adjustment: bool
    processing_status: str
    processed_at: datetime | None = None
    error_reason: str | None = None
    ledger_entry: LedgerEntryDetail | None = None
    orphan_state: OrphanDetail | None = None


class BusinessDayCloseResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    store_id: str
    accounting_date: date
    status: str
    closed_at: datetime
    closed_snapshot_hash: str
    next_accounting_date: date
    already_closed: bool


class GiftCardResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    card_id: str
    balance_minor: int
    offline_cap_minor: int
    overspend_total_minor: int
    status: str
    version: int
    created_at: datetime
    updated_at: datetime


class StoreEscrowResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    store_id: str
    escrow_budget_minor: int
    escrow_used_minor: int
    overspend_loss_minor: int
    updated_at: datetime


class RebuildReadModelsResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    before_hash: str
    after_hash: str
    before_daily_summary_hash: str
    after_daily_summary_hash: str
    before_loyalty_hash: str
    after_loyalty_hash: str
    matched: bool
    rows_rebuilt: int
    loyalty_accounts_rebuilt: int
    used_snapshot_id: int | None = None
    snapshot_last_raw_event_id: int | None = None
    replayed_events_count: int


class LoyaltyAccountResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    customer_id: str
    p_total: int
    n_total: int
    net_balance: int
    available_balance: int
    op_count: int
    updated_at: datetime


class SnapshotCreateResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    snapshot_id: int
    last_raw_event_id: int
    daily_summary_hash: str
    loyalty_hash: str
    daily_summary_rows_count: int
    loyalty_accounts_count: int
    created_at: datetime
