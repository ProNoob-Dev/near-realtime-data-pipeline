# Sales Dashboard, Fresh Every 5 Minutes

Near real-time data pipeline behind a sales dashboard. Manager ko kal ka number nahi chahiye.

This pipeline captures every order change from a CDC-style feed, applies the
changes in small micro-batches every few minutes, and keeps the dashboard
fresh every 5 minutes: revenue, orders, units, average order, top products
and revenue by city (cancelled orders excluded). It is built to be safe: re-running a batch changes nothing,
and a source schema change does not break the load.

**Live demo:** https://pronoob-dev.github.io/near-realtime-data-pipeline/
(the freshness clock on the page moves batch by batch when you press replay)

![Animated flow: source orders to CDC feed to micro-batch to target table](docs/flow.svg)

![Demo: freshness clock at 3.0 minutes behind live, with the run numbers](docs/og.svg)

## Why micro-batch, not nightly or full streaming?

| Approach | How stale is the report? | Cost to run |
|---|---|---|
| Nightly batch | Up to ~24 hours | Cheapest, simplest |
| **Micro-batch (this project)** | **~3 minutes** | **Small batches, easy retry and backfill** |
| True streaming | ~seconds | A platform to run and monitor all day |

Minutes-fresh covers almost every operational report. Seconds-fresh is for
fraud checks and live pricing, and it costs much more to operate.

## What happens, in plain words

1. **Source orders** are created, updated (placed → shipped → delivered) and
   sometimes deleted.
2. **CDC feed** turns each change into an event with a sequence number (LSN),
   in exact order. This is the same idea Debezium uses on a database log;
   here the feed is simulated deterministically so anyone can run it.
3. **Micro-batch** collects events for a few minutes, then applies them
   together. Small and often beats big and nightly.
4. **Target table** receives incremental upserts: insert if new, update if
   present, delete if removed. Reports read this table, ~3 minutes fresh.

## One order, start to finish

Order #1 (Bengaluru, 26 Jute Bags, ₹17,149) shows the whole idea:

1. **LSN 1001, create** — order placed at 09:00, schema v1 (no channel yet).
2. **Batch 1** — upserted into the target; missing v2 columns get defaults
   (`discount_pct = 0`, `channel = "unknown"`).
3. **LSN 1061, update** — status becomes delivered at 09:15; the same row is
   updated in place, never duplicated.
4. **Replay** — re-running that batch applies 0 events, because its LSNs are
   already recorded as applied.

## Numbers from the demo run

| | |
|---|---|
| Change events | 93 (60 creates, 30 updates, 3 deletes) |
| Micro-batches | 10 batches of 10 events |
| Orders in target | 57 live orders, no duplicates from updates |
| Average freshness lag | 3.0 minutes |
| Replay proof | Last batch applied twice on purpose; second time applied **0** events |
| Schema change | 75 events on v1, 18 on v2 after `discount_pct` + `channel` were added |

## The three ideas

- **Incremental upsert** — only changed rows move. No full reloads.
- **Idempotent loads** — the target remembers the last LSN applied, so
  retries and backfills are safe. A batch can run twice; it lands once.
- **Schema evolution** — old v1 events missing the new columns get defaults
  (`discount_pct = 0`, `channel = "unknown"`) instead of failing the load.

## Run it

```bash
pip install -r requirements.txt -r requirements-dev.txt
python -m app.pipeline     # replay the CDC feed, write docs/demo.json
pytest -q                  # upsert, idempotency and schema tests
uvicorn app.api:app        # optional local API: /health /freshness /orders
```

No account, no paid key. Python + SQLite for the pipeline, FastAPI only as
the optional serving layer (Redis cache optional via `REDIS_URL`).

## Layout

```
app/changefeed.py   CDC-style change feed simulation (LSN-ordered events)
app/pipeline.py     micro-batch upserts, idempotency guard, schema defaults
app/api.py          optional FastAPI serving layer
dags/               Airflow-style DAG (every 5 minutes in production)
docs/               GitHub Pages demo: freshness clock + batch replay
tests/              pytest suite
.github/workflows/  CI, Pages deploy, daily demo-data refresh
```

GitHub Actions runs the tests on every push, deploys the demo to Pages, and
refreshes the demo numbers daily (those refresh commits come from the
Actions bot; the code is mine).

## Why these choices

- **Micro-batch over true streaming** — minutes-fresh is enough for most
  reporting, and batches are far simpler to make idempotent and to backfill.
- **LSN as the watermark** — one number answers "what have I already
  applied?", which is what makes re-runs safe.
- **SQLite** — the upsert logic is plain SQL (`ON CONFLICT DO UPDATE`), the
  same shape it takes in Postgres or a warehouse MERGE.
