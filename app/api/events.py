from __future__ import annotations

from typing import Any
from uuid import UUID

from fastapi import APIRouter, HTTPException, status
from psycopg.rows import dict_row
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from app.db.connection import get_connection
from app.schemas.events import POS_EVENT_ADAPTER, PosEvent
from app.schemas.responses import (
    BatchIngestResponse,
    EventAck,
    EventDetailResponse,
    LedgerEntryDetail,
    LedgerLineDetail,
    OrphanDetail,
)

router = APIRouter(tags=["events"])


class BatchIngestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    events: list[Any] = Field(..., min_length=1, max_length=1000)


def _extract_event_id_str(raw_item: Any) -> str | None:
    if isinstance(raw_item, dict) and "event_id" in raw_item:
        val = raw_item["event_id"]
        return str(val) if val is not None else None
    return None


@router.post(
    "/events/batch",
    response_model=BatchIngestResponse,
    status_code=status.HTTP_200_OK,
)
def ingest_event_batch(request: BatchIngestRequest) -> BatchIngestResponse:
    """Validate events individually and bulk-insert valid unique events idempotently."""
    parsed_unique: dict[UUID, PosEvent] = {}
    unique_indices: dict[int, UUID] = {}
    interim_acks: dict[int, EventAck] = {}
    seen_in_batch: set[UUID] = set()

    for idx, raw_item in enumerate(request.events):
        try:
            event = POS_EVENT_ADAPTER.validate_python(raw_item)
        except ValidationError as exc:
            first_err = exc.errors()[0]
            loc = ".".join(str(part) for part in first_err.get("loc", ()))
            msg = first_err.get("msg", "Validation error")
            detail = f"{loc}: {msg}" if loc else msg
            interim_acks[idx] = EventAck(
                index=idx,
                event_id=_extract_event_id_str(raw_item),
                status="rejected",
                error=detail,
            )
            continue

        if event.event_id in seen_in_batch:
            interim_acks[idx] = EventAck(
                index=idx,
                event_id=str(event.event_id),
                status="duplicate",
            )
            continue

        seen_in_batch.add(event.event_id)
        parsed_unique[event.event_id] = event
        unique_indices[idx] = event.event_id

    inserted_ids: set[UUID] = set()
    if parsed_unique:
        # Sort by event_id to enforce deterministic lock order across concurrent replicas
        sorted_events = sorted(parsed_unique.values(), key=lambda e: str(e.event_id))
        event_ids = [e.event_id for e in sorted_events]
        event_types = [e.event_type for e in sorted_events]
        store_ids = [e.store_id for e in sorted_events]
        terminal_ids = [e.terminal_id for e in sorted_events]
        parent_event_ids = [getattr(e, "parent_event_id", None) for e in sorted_events]
        currencies = [e.currency for e in sorted_events]
        is_offlines = [e.is_offline for e in sorted_events]
        event_times = [e.event_time for e in sorted_events]
        payloads = [e.model_dump_json() for e in sorted_events]

        with get_connection() as conn:
            with conn.transaction():
                with conn.cursor(row_factory=dict_row) as cur:
                    rows = cur.execute(
                        """
                        INSERT INTO raw_events (
                            event_id, event_type, store_id, terminal_id, parent_event_id,
                            currency, is_offline, event_time, payload
                        )
                        SELECT * FROM unnest(
                            %s::uuid[],
                            %s::text[],
                            %s::text[],
                            %s::text[],
                            %s::uuid[],
                            %s::text[],
                            %s::boolean[],
                            %s::timestamptz[],
                            %s::jsonb[]
                        )
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING event_id
                        """,
                        (
                            event_ids,
                            event_types,
                            store_ids,
                            terminal_ids,
                            parent_event_ids,
                            currencies,
                            is_offlines,
                            event_times,
                            payloads,
                        ),
                    ).fetchall()
                    inserted_ids = {row["event_id"] for row in rows}

    results: list[EventAck] = []
    accepted_count = 0
    duplicate_count = 0
    rejected_count = 0

    for idx in range(len(request.events)):
        if idx in interim_acks:
            ack = interim_acks[idx]
            if ack.status == "rejected":
                rejected_count += 1
            else:
                duplicate_count += 1
            results.append(ack)
            continue

        eid = unique_indices[idx]
        if eid in inserted_ids:
            accepted_count += 1
            results.append(EventAck(index=idx, event_id=str(eid), status="accepted"))
        else:
            duplicate_count += 1
            results.append(EventAck(index=idx, event_id=str(eid), status="duplicate"))

    return BatchIngestResponse(
        accepted=accepted_count,
        duplicate=duplicate_count,
        rejected=rejected_count,
        results=results,
    )


@router.get(
    "/events/{event_id}",
    response_model=EventDetailResponse,
)
def get_event_detail(event_id: UUID) -> EventDetailResponse:
    """Inspect raw event processing status, posted ledger entry, and orphan state."""
    with get_connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            raw_row = cur.execute(
                """
                SELECT event_id, event_type, store_id, terminal_id, parent_event_id,
                       currency, is_offline, event_time, ingested_time,
                       accounting_date, is_late_adjustment, processing_status,
                       processed_at, error_reason
                FROM raw_events
                WHERE event_id = %s
                """,
                (event_id,),
            ).fetchone()

            if raw_row is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Event {event_id} not found",
                )

            ledger_detail: LedgerEntryDetail | None = None
            entry_row = cur.execute(
                """
                SELECT id, store_id, accounting_date, event_type,
                       is_adjustment, currency, created_at
                FROM ledger_entries
                WHERE event_id = %s
                """,
                (event_id,),
            ).fetchone()
            if entry_row is not None:
                line_rows = cur.execute(
                    """
                    SELECT account_code, debit_minor, credit_minor
                    FROM ledger_lines
                    WHERE entry_id = %s
                    ORDER BY id
                    """,
                    (entry_row["id"],),
                ).fetchall()
                ledger_detail = LedgerEntryDetail(
                    **entry_row,
                    lines=[LedgerLineDetail(**lr) for lr in line_rows],
                )

            orphan_detail: OrphanDetail | None = None
            orphan_row = cur.execute(
                """
                SELECT parent_event_id, status, expires_at,
                       resolved_at, resolved_by_event_id
                FROM orphan_events
                WHERE event_id = %s
                """,
                (event_id,),
            ).fetchone()
            if orphan_row is not None:
                orphan_detail = OrphanDetail(**orphan_row)

    return EventDetailResponse(
        **raw_row,
        ledger_entry=ledger_detail,
        orphan_state=orphan_detail,
    )
