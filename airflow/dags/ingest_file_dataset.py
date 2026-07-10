"""Airflow DAG: manually-triggered ingestion of the Kaggle 'Global Weather
Repository' CSV (downloaded by hand into data/sample/ — see README) through
raw -> staging -> curated, reusing the same transform and anomaly-enrichment
logic as the API-sourced DAG (common/transforms.py).
"""
from __future__ import annotations

import glob
import io
import logging
import os
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

from common import db
from common.config import settings
from common.storage import ensure_buckets, get_bytes, put_bytes, read_parquet, utc_now_compact, write_parquet
from common.transforms import enrich_with_stats, normalize_file_dataframe

logger = logging.getLogger(__name__)

default_args = {
    "owner": "data-lake",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

SOURCE_CSV_GLOB = "/opt/airflow/data/sample/*.csv"
STAGING_KEY = "file/global_weather_repository.parquet"


def load_raw_file(**context) -> None:
    ensure_buckets()
    matches = glob.glob(SOURCE_CSV_GLOB)
    if not matches:
        raise AirflowException(
            f"load_raw_file: no CSV found matching {SOURCE_CSV_GLOB} — "
            "download the Kaggle 'Global Weather Repository' CSV into data/sample/ first (see README)"
        )
    local_path = matches[0]
    ts = utc_now_compact()
    key = f"file/global_weather_repository/{ts}_{os.path.basename(local_path)}"

    with open(local_path, "rb") as f:
        put_bytes(settings.raw_bucket, key, f.read(), content_type="text/csv")

    context["ti"].xcom_push(key="raw_key", value=key)


def raw_to_staging_file(**context) -> None:
    ti = context["ti"]
    raw_key = ti.xcom_pull(task_ids="load_raw_file", key="raw_key")
    if not raw_key:
        raise AirflowException("raw_to_staging_file: no raw_key found in XCom")

    raw_bytes = get_bytes(settings.raw_bucket, raw_key)
    raw_df = pd.read_csv(io.BytesIO(raw_bytes))
    df = normalize_file_dataframe(raw_df)
    if df.empty:
        raise AirflowException("raw_to_staging_file: normalization produced zero valid rows")

    # The CSV is a full snapshot, so staging is overwritten (not appended) each run.
    write_parquet(settings.staging_bucket, STAGING_KEY, df)

    ti.xcom_push(key="row_count", value=len(df))


def staging_to_curated_file(**context) -> None:
    ti = context["ti"]
    row_count = ti.xcom_pull(task_ids="raw_to_staging_file", key="row_count")
    if not row_count:
        raise AirflowException("staging_to_curated_file: no row_count found in XCom")

    df = read_parquet(settings.staging_bucket, STAGING_KEY)

    try:
        # Full-snapshot reload: clear this source's previous rows first so
        # re-triggering the DAG doesn't accumulate duplicates.
        db.delete_source_records("file")
        enriched = enrich_with_stats(df)
        rows_written = db.upsert_curated_records(enriched)
        db.log_pipeline_run(source="file", rows_processed=rows_written, status="success")
    except Exception as exc:
        db.log_pipeline_run(source="file", rows_processed=0, status="failed", message=str(exc))
        raise AirflowException(f"staging_to_curated_file: failed to write curated records: {exc}")


with DAG(
    dag_id="ingest_file_dataset",
    description="Manually-triggered ingestion of the Kaggle Global Weather Repository CSV",
    default_args=default_args,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["weather", "file", "ingestion"],
) as dag:
    load_raw = PythonOperator(task_id="load_raw_file", python_callable=load_raw_file)
    to_staging = PythonOperator(task_id="raw_to_staging_file", python_callable=raw_to_staging_file)
    to_curated = PythonOperator(task_id="staging_to_curated_file", python_callable=staging_to_curated_file)

    load_raw >> to_staging >> to_curated
