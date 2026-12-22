"""Optional local serving layer. The GitHub Pages demo needs no server.

Run locally:  uvicorn app.api:app --reload
Redis is optional: set REDIS_URL to cache /freshness; without it, in-memory.
"""
from __future__ import annotations

import os

from fastapi import FastAPI

from app.pipeline import run

app = FastAPI(title="Near Real-Time Data Pipeline")
_cache: dict = {}


def _summary() -> dict:
    if "summary" not in _cache:
        _cache["summary"] = run()
    return _cache["summary"]


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "redis": bool(os.getenv("REDIS_URL"))}


@app.get("/freshness")
def freshness() -> dict:
    s = _summary()
    return {"avg_lag_minutes": s["avg_lag_minutes"], "batches": s["batches"],
            "events_total": s["events_total"]}


@app.get("/orders")
def orders(limit: int = 8) -> dict:
    return {"orders": _summary()["sample_rows"][:limit]}
