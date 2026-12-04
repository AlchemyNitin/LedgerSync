from __future__ import annotations

from contextlib import asynccontextmanager
import os

from fastapi import FastAPI

from app.api.admin import router as admin_router
from app.api.events import router as events_router
from app.api.gift_cards import router as gift_cards_router
from app.api.loyalty import router as loyalty_router
from app.api.reports import router as reports_router
from app.api.stores import router as stores_router
from app.db.connection import close_pool, init_pool, run_migrations


@asynccontextmanager
async def lifespan(_app: FastAPI):
    run_migrations()
    init_pool()
    try:
        yield
    finally:
        close_pool()


app = FastAPI(
    title="Offline-First POS Ledger",
    lifespan=lifespan,
    telemetry={
        "tracing": False,
        "metrics": False,
        "logs": False,
    },
)

app.include_router(events_router, prefix="/api/v1")
app.include_router(reports_router, prefix="/api/v1")
app.include_router(stores_router, prefix="/api/v1")
app.include_router(gift_cards_router, prefix="/api/v1")
app.include_router(loyalty_router, prefix="/api/v1")
app.include_router(admin_router, prefix="/api/v1")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "replica": os.getenv("REPLICA_ID", "unknown")}
