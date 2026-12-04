import os
from fastapi import FastAPI

app = FastAPI(
    title="Offline-First POS Ledger",
    telemetry={
        "tracing": False,
        "metrics": False,
        "logs": False,
    },
)

@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "replica": os.getenv("REPLICA_ID", "unknown")}