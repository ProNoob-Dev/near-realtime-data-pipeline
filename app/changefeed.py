"""CDC-style change feed simulation.

A real CDC tool (Debezium etc.) reads the database transaction log and emits
one event per row change, in order, each with a log sequence number (LSN).
This module simulates that feed deterministically so the pipeline, the tests
and the demo all see the same events. No database or paid service needed.
"""
from __future__ import annotations

import random
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone

CITIES = ["Pune", "Mumbai", "Bengaluru", "Delhi", "Hyderabad", "Chennai"]
PRODUCTS = ["Cotton Towel", "Jute Bag", "Bedsheet Set", "Kitchen Apron", "Bagasse Plate"]
STATUSES = ["placed", "packed", "shipped", "delivered", "cancelled"]


@dataclass
class ChangeEvent:
    lsn: int                 # log sequence number: strict order of changes
    op: str                  # "c" create, "u" update, "d" delete (Debezium style)
    order_id: int
    schema_version: int      # 1 = original columns, 2 = discount_pct + channel added
    changed_at: str          # when the source row changed (ISO, UTC)
    after: dict | None       # row image after the change; None for deletes

    def to_dict(self) -> dict:
        return asdict(self)


def generate_feed(n_orders: int = 60, seed: int = 7) -> list[ChangeEvent]:
    """60 orders created, then updates, a few deletes, and a schema change midway.

    Events before the schema change carry schema_version 1 (no discount_pct,
    no channel). Events after it carry version 2. The pipeline must handle both.
    """
    rng = random.Random(seed)
    base = datetime(2026, 12, 22, 9, 0, tzinfo=timezone.utc)
    events: list[ChangeEvent] = []
    lsn = 1000

    def emit(op: str, order_id: int, after: dict | None, minute: int) -> None:
        nonlocal lsn
        lsn += 1
        version = 1 if minute < 30 else 2   # schema evolves 30 minutes in
        events.append(ChangeEvent(
            lsn=lsn, op=op, order_id=order_id, schema_version=version,
            changed_at=(base + timedelta(minutes=minute)).isoformat(), after=after,
        ))

    rows: dict[int, dict] = {}
    for oid in range(1, n_orders + 1):
        row = {
            "order_id": oid,
            "city": rng.choice(CITIES),
            "product": rng.choice(PRODUCTS),
            "qty": rng.randint(1, 40),
            "amount_inr": rng.randrange(499, 20000, 50),
            "status": "placed",
        }
        rows[oid] = row
        emit("c", oid, dict(row), minute=oid // 4)

    # Status updates spread over the next hour; some land after the schema change.
    for oid in range(1, n_orders + 1, 2):
        row = dict(rows[oid])
        row["status"] = rng.choice(STATUSES[1:])
        minute = 15 + oid // 2
        if minute >= 30:
            row["discount_pct"] = rng.choice([0, 5, 10])
            row["channel"] = rng.choice(["web", "app", "store"])
        rows[oid] = row
        emit("u", oid, row, minute=minute)

    # A handful of deletes (test orders removed at source).
    for oid in (5, 17, 42):
        emit("d", oid, None, minute=48 + oid // 10)

    events.sort(key=lambda e: e.lsn)
    return events
