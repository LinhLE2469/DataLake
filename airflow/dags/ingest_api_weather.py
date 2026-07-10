"""Airflow DAG: polls Open-Meteo (weather + air quality) for a fixed list of
cities on an hourly schedule, and pushes the result through
raw -> staging -> curated.

Task-to-task handoff (which raw object keys were written, which staging
parquet key/row-count to read back) goes through XCom, per the assignment's
suggestion to experiment with it once a DAG has more than one moving part.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

from common.config import CITIES, settings
from common.db import log_pipeline_run, upsert_curated_records
from common.storage import append_parquet, ensure_buckets, get_json, put_json, read_parquet, utc_now_compact
from common.transforms import enrich_with_stats, normalize_open_meteo_batch

logger = logging.getLogger(__name__)

default_args = {
    "owner": "data-lake",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def fetch_open_meteo(**context) -> None:
    ensure_buckets()
    ts = utc_now_compact()
    raw_keys = []

    for city in CITIES:
        try:
            weather_resp = requests.get(
                settings.open_meteo_weather_url,
                params={
                    "latitude": city["latitude"],
                    "longitude": city["longitude"],
                    "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
                    "timezone": "UTC",
                },
                timeout=15,
            )
            weather_resp.raise_for_status()

            aq_resp = requests.get(
                settings.open_meteo_air_quality_url,
                params={
                    "latitude": city["latitude"],
                    "longitude": city["longitude"],
                    "current": "pm2_5,pm10,carbon_monoxide,nitrogen_dioxide,ozone,us_aqi",
                    "timezone": "UTC",
                },
                timeout=15,
            )
            aq_resp.raise_for_status()

            payload = {
                "city": city,
                "weather": weather_resp.json(),
                "air_quality": aq_resp.json(),
                "fetched_at": ts,
            }
            key = f"api/open_meteo/{city['city'].replace(' ', '_')}/{ts}.json"
            put_json(settings.raw_bucket, key, payload)
            raw_keys.append(key)
        except requests.RequestException as exc:
            # One city failing (rate limit, timeout, ...) shouldn't sink the whole run.
            logger.error("Failed to fetch Open-Meteo data for %s: %s", city["city"], exc)

    if not raw_keys:
        raise AirflowException("fetch_open_meteo: no city data could be fetched this run")

    ti = context["ti"]
    ti.xcom_push(key="raw_keys", value=raw_keys)
    ti.xcom_push(key="batch_ts", value=ts)


def raw_to_staging(**context) -> None:
    ti = context["ti"]
    raw_keys = ti.xcom_pull(task_ids="fetch_open_meteo", key="raw_keys")
    batch_ts = ti.xcom_pull(task_ids="fetch_open_meteo", key="batch_ts")
    if not raw_keys:
        raise AirflowException("raw_to_staging: no raw_keys found in XCom")

    raw_objects = [get_json(settings.raw_bucket, key) for key in raw_keys]
    df = normalize_open_meteo_batch(raw_objects)
    if df.empty:
        raise AirflowException("raw_to_staging: normalization produced zero valid rows")

    staging_key = f"api/{batch_ts[:8]}/weather_air_quality.parquet"
    append_parquet(settings.staging_bucket, staging_key, df)

    ti.xcom_push(key="staging_key", value=staging_key)
    ti.xcom_push(key="row_count", value=len(df))


def staging_to_curated(**context) -> None:
    ti = context["ti"]
    staging_key = ti.xcom_pull(task_ids="raw_to_staging", key="staging_key")
    row_count = ti.xcom_pull(task_ids="raw_to_staging", key="row_count")
    if not staging_key:
        raise AirflowException("staging_to_curated: no staging_key found in XCom")

    # append_parquet always appends new rows at the tail, in the order written above.
    df = read_parquet(settings.staging_bucket, staging_key).tail(row_count)

    try:
        enriched = enrich_with_stats(df)
        rows_written = upsert_curated_records(enriched)
        log_pipeline_run(source="api", rows_processed=rows_written, status="success")
    except Exception as exc:
        log_pipeline_run(source="api", rows_processed=0, status="failed", message=str(exc))
        raise AirflowException(f"staging_to_curated: failed to write curated records: {exc}")


with DAG(
    dag_id="ingest_api_weather",
    description="Poll Open-Meteo weather + air quality for a fixed city list and push through raw/staging/curated",
    default_args=default_args,
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["weather", "api", "ingestion"],
) as dag:
    fetch = PythonOperator(task_id="fetch_open_meteo", python_callable=fetch_open_meteo)
    to_staging = PythonOperator(task_id="raw_to_staging", python_callable=raw_to_staging)
    to_curated = PythonOperator(task_id="staging_to_curated", python_callable=staging_to_curated)

    fetch >> to_staging >> to_curated
