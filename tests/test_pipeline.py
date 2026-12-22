from app.changefeed import generate_feed
from app.pipeline import apply_batch, connect, run


def test_feed_has_cdc_ops_and_schema_change():
    feed = generate_feed()
    assert {e.op for e in feed} == {"c", "u", "d"}
    assert {e.schema_version for e in feed} == {1, 2}
    assert [e.lsn for e in feed] == sorted(e.lsn for e in feed)


def test_upsert_updates_in_place_not_duplicate():
    feed = generate_feed()
    conn = connect()
    apply_batch(conn, feed)
    count = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    assert count == 57  # 60 created - 3 deleted, updates did not duplicate


def test_idempotent_replay_changes_nothing():
    feed = generate_feed()
    conn = connect()
    apply_batch(conn, feed[:10])
    before = conn.execute("SELECT COUNT(*), SUM(amount_inr) FROM orders").fetchone()
    stats = apply_batch(conn, feed[:10])          # same batch again (a retry)
    after = conn.execute("SELECT COUNT(*), SUM(amount_inr) FROM orders").fetchone()
    assert stats["applied"] == 0 and stats["skipped_replay"] == 10
    assert before == after


def test_schema_evolution_defaults_filled():
    conn = connect()
    apply_batch(conn, generate_feed())
    nulls = conn.execute(
        "SELECT COUNT(*) FROM orders WHERE discount_pct IS NULL OR channel IS NULL"
    ).fetchone()[0]
    assert nulls == 0                              # v1 rows got defaults, load never broke


def test_run_summary_and_replay_proof():
    s = run()
    assert s["orders_in_target"] == 57
    assert s["deletes_applied"] == 3
    assert s["replay_applied"] == 0
    assert s["schema_v1_events"] > 0 and s["schema_v2_events"] > 0
    assert s["avg_lag_minutes"] >= 0


def test_delete_removes_row_and_watermark_advances():
    feed = generate_feed()
    conn = connect()
    apply_batch(conn, feed)
    gone = conn.execute(
        "SELECT COUNT(*) FROM orders WHERE order_id IN (5, 17, 42)").fetchone()[0]
    last_lsn = conn.execute("SELECT last_lsn FROM pipeline_state").fetchone()[0]
    assert gone == 0
    assert last_lsn == feed[-1].lsn


def test_overlapping_retry_only_applies_new_events():
    feed = generate_feed()
    conn = connect()
    apply_batch(conn, feed[:10])
    stats = apply_batch(conn, feed[5:15])   # retry window overlaps applied LSNs
    assert stats["skipped_replay"] == 5
    assert stats["applied"] == 5


def test_sales_dashboard_metrics():
    s = run()
    d = s["dashboard"]
    assert d["refresh_minutes"] == 5
    assert d["revenue_inr"] == s["revenue_inr"] > 0
    assert d["orders"] > 0 and d["units_sold"] > 0
    assert d["top_products"] and d["top_products"][0]["revenue_inr"] >= d["top_products"][-1]["revenue_inr"]
    assert sum(c["revenue_inr"] for c in d["revenue_by_city"]) == d["revenue_inr"]
