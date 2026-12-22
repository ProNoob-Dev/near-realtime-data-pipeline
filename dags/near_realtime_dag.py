"""Airflow-style DAG definition (visual/reference; the demo runs on GitHub Actions).

In production this DAG runs every 5 minutes: read new CDC events since the
last LSN, apply one micro-batch, check freshness, publish metrics.
"""
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # Airflow not installed locally; file still documents the DAG
    DAG = None

if DAG:
    from datetime import datetime

    from app.pipeline import main

    with DAG("near_realtime_orders", schedule="*/5 * * * *",
             start_date=datetime(2026, 12, 22), catchup=False) as dag:
        PythonOperator(task_id="apply_micro_batch", python_callable=main)
