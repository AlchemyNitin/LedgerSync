from __future__ import annotations

from datetime import date

from fastapi import APIRouter, HTTPException, status
from psycopg.rows import dict_row

from app.db.connection import get_connection
from app.schemas.responses import DailySalesReportResponse

router = APIRouter(tags=["reports"])


@router.get(
    "/reports/daily/{store_id}/{accounting_date}",
    response_model=DailySalesReportResponse,
)
def get_daily_sales_report(
    store_id: str,
    accounting_date: date,
) -> DailySalesReportResponse:
    """Return daily_sales_summary totals for a store and accounting date."""
    with get_connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            row = cur.execute(
                """
                SELECT store_id, accounting_date, currency,
                       gross_sales_minor, returns_minor, voids_minor,
                       net_sales_minor, tax_minor, giftcard_redeemed_minor,
                       giftcard_overspend_loss_minor, late_adjustments_net_minor,
                       event_count, updated_at
                FROM daily_sales_summary
                WHERE store_id = %s AND accounting_date = %s
                """,
                (store_id, accounting_date),
            ).fetchone()

    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No daily summary found for store_id={store_id} accounting_date={accounting_date}",
        )

    return DailySalesReportResponse(**row)
