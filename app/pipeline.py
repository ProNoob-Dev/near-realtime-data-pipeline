"""Near real-time micro-batch pipeline.

Every few minutes a small batch of CDC events is applied to the target table
with incremental upserts. Three ideas carry the whole project:

1. Incremental upsert  - insert new orders, update changed ones, delete removed
                         ones. Never reload the whole table.
2. Idempotent loads    - each batch has an id and the target remembers the last
                         LSN applied, so re-running a batch (retry, backfill)
                         changes nothing the second time.
3. Schema evolution    - v1 events lack discount_pct/channel; they are filled
                         with defaults instead of breaking the load.

Run:  python -m app.pipeline     (writes data/target.db + docs/demo.json)
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from app.changefeed import ChangeEvent, generate_feed

ROOT = Path(__file__).resolve().parent.parent
BATCH_SIZE = 10            # events per micro-batch
REFRESH_MINUTES = 5        # sales dashboard refreshes every 5 minutes
DEFAULTS = {"discount_pct": 0, "channel": "unknown"}   # schema v2 defaults for v1 rows

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id INTEGER PRIMARY KEY, city TEXT, product TEXT, qty INTEGER,
    amount_inr INTEGER, status TEXT, discount_pct INTEGER, channel TEXT,
    last_lsn INTEGER
);
CREATE TABLE IF NOT EXISTS pipeline_state (
    id INTEGER PRIMARY KEY CHECK (id = 1), last_lsn INTEGER, batches_applied INTEGER
);
INSERT OR IGNORE INTO pipeline_state VALUES (1, 0, 0);
"""


def connect(path: str | Path = ":memory:") -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


def _normalise(event: ChangeEvent) -> dict:
    """Fill schema-v2 columns with defaults when an old v1 event arrives."""
    row = {**DEFAULTS, **(event.after or {})}
    return row


def apply_batch(conn: sqlite3.Connection, batch: list[ChangeEvent]) -> dict:
    """Apply one micro-batch. Safe to call twice with the same batch."""
    last_lsn = conn.execute("SELECT last_lsn FROM pipeline_state").fetchone()[0]
    fresh = [e for e in batch if e.lsn > last_lsn]      # idempotency guard
    stats = {"batch_events": len(batch), "applied": 0, "skipped_replay": len(batch) - len(fresh),
             "inserts": 0, "updates": 0, "deletes": 0, "schema_v1": 0, "schema_v2": 0}
    for e in fresh:
        stats[f"schema_v{e.schema_version}"] += 1
        if e.op == "d":
            cur = conn.execute("DELETE FROM orders WHERE order_id = ?", (e.order_id,))
            stats["deletes"] += cur.rowcount
        else:
            row = _normalise(e)
            exists = conn.execute("SELECT 1 FROM orders WHERE order_id = ?", (e.order_id,)).fetchone()
            conn.execute(
                """INSERT INTO orders VALUES (:order_id,:city,:product,:qty,:amount_inr,
                   :status,:discount_pct,:channel,:lsn)
                   ON CONFLICT(order_id) DO UPDATE SET city=:city, product=:product,
                   qty=:qty, amount_inr=:amount_inr, status=:status,
                   discount_pct=:discount_pct, channel=:channel, last_lsn=:lsn""",
                {**row, "lsn": e.lsn},
            )
            stats["updates" if exists else "inserts"] += 1
        stats["applied"] += 1
    if fresh:
        conn.execute(
            "UPDATE pipeline_state SET last_lsn = ?, batches_applied = batches_applied + 1",
            (max(e.lsn for e in fresh),),
        )
    conn.commit()
    return stats


def run(feed: list[ChangeEvent] | None = None, db_path: str | Path = ":memory:") -> dict:
    """Replay the whole feed in micro-batches and summarise freshness + result."""
    feed = feed if feed is not None else generate_feed()
    conn = connect(db_path)
    batches = [feed[i:i + BATCH_SIZE] for i in range(0, len(feed), BATCH_SIZE)]
    timeline = []
    for i, batch in enumerate(batches, 1):
        stats = apply_batch(conn, batch)
        # Freshness: a micro-batch closes every 5 minutes, so a change waits
        # 0-5 min for the next batch plus ~1 min to apply. Simulated lag 2-4 min.
        lag_min = 2 + (i % 3)
        timeline.append({"batch": i, "events": len(batch), "lag_minutes": lag_min, **stats})

    # Prove idempotency: replay the last batch, expect zero applied.
    replay = apply_batch(conn, batches[-1])

    rows = [dict(r) for r in conn.execute("SELECT * FROM orders ORDER BY order_id")]
    live = [r for r in rows if r["status"] != "cancelled"]
    def agg(key):
        out = {}
        for r in live:
            a = out.setdefault(r[key], {"name": r[key], "orders": 0, "revenue_inr": 0, "units": 0})
            a["orders"] += 1; a["revenue_inr"] += r["amount_inr"]; a["units"] += r["qty"]
        return sorted(out.values(), key=lambda x: -x["revenue_inr"])
    dashboard = {
        "refresh_minutes": REFRESH_MINUTES,
        "revenue_inr": sum(r["amount_inr"] for r in live),
        "orders": len(live),
        "units_sold": sum(r["qty"] for r in live),
        "avg_order_inr": round(sum(r["amount_inr"] for r in live) / max(len(live), 1)),
        "top_products": agg("product")[:5],
        "revenue_by_city": agg("city"),
        "revenue_by_channel": agg("channel"),
    }
    summary = {
        "events_total": len(feed),
        "batches": len(batches),
        "batch_size": BATCH_SIZE,
        "orders_in_target": len(rows),
        "revenue_inr": sum(r["amount_inr"] for r in rows if r["status"] != "cancelled"),
        "deletes_applied": sum(t["deletes"] for t in timeline),
        "schema_v1_events": sum(t["schema_v1"] for t in timeline),
        "schema_v2_events": sum(t["schema_v2"] for t in timeline),
        "avg_lag_minutes": round(sum(t["lag_minutes"] for t in timeline) / len(timeline), 1),
        "replay_applied": replay["applied"],
        "replay_skipped": replay["skipped_replay"],
        "timeline": timeline,
        "dashboard": dashboard,
        "sample_rows": rows[:8],
        "status_counts": {s: sum(1 for r in rows if r["status"] == s)
                          for s in sorted({r["status"] for r in rows})},
    }
    conn.close()
    return summary


def main() -> None:
    (ROOT / "data").mkdir(exist_ok=True)
    db = ROOT / "data" / "target.db"
    db.unlink(missing_ok=True)
    summary = run(db_path=db)
    (ROOT / "docs" / "demo.json").write_text(json.dumps(summary, indent=2))
    print(f"{summary['events_total']} events, {summary['batches']} micro-batches, "
          f"{summary['orders_in_target']} orders in target, "
          f"avg lag {summary['avg_lag_minutes']} min, replay applied {summary['replay_applied']}")


if __name__ == "__main__":
    main()
