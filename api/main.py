"""API Gateway for the weather/air-quality data lake.

Exposes read access to all three zones plus health/stats endpoints, per the
assignment's requirements. Reuses common/storage.py and common/db.py — the
exact same modules the Airflow DAGs use — so there is a single code path
for talking to MinIO and Postgres.
"""
import io
import json
from datetime import datetime
from typing import Optional

import pandas as pd
from botocore.exceptions import ClientError
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

from common import db
from common.config import settings
from common.storage import bucket_stats, ensure_buckets, get_bytes, get_s3_client, list_objects

app = FastAPI(
    title="Weather & Air Quality Data Lake — API Gateway",
    description="Read access to the raw / staging / curated zones of the data lake.",
    version="1.0.0",
)


@app.on_event("startup")
def on_startup() -> None:
    # Buckets may not exist yet if no Airflow DAG has run — create them so
    # /raw and /staging don't 404 with NoSuchBucket on a fresh stack.
    ensure_buckets()


# Checks whether MinIO (raw/staging) and Postgres (curated) are reachable.
# Used for monitoring and to know when the stack is ready after `docker
# compose up`. Returns 503 if either service is unreachable.
@app.get("/health")
def health():
    s3_ok = True
    try:
        get_s3_client().list_buckets()
    except Exception:
        s3_ok = False

    db_ok = db.health_check()
    status = "ok" if (s3_ok and db_ok) else "degraded"
    body = {
        "status": status,
        "services": {
            "minio": "ok" if s3_ok else "unreachable",
            "postgres": "ok" if db_ok else "unreachable",
        },
        "checked_at": datetime.utcnow().isoformat() + "Z",
    }
    return JSONResponse(body, status_code=200 if status == "ok" else 503)


# Lists objects in the "raw" bucket (MinIO) — untouched data: original
# Open-Meteo JSON or the raw Kaggle CSV. Use `prefix` to filter by source,
# e.g. prefix=api/ or prefix=file/.
@app.get("/raw")
def list_raw(
    prefix: str = Query("", description="Key prefix filter, e.g. 'api/' or 'file/'"),
    limit: int = Query(100, ge=1, le=1000),
):
    return {"bucket": settings.raw_bucket, "objects": list_objects(settings.raw_bucket, prefix=prefix, limit=limit)}


# Fetches ONE specific object from "raw", by key as returned from /raw
# above (e.g. api/open_meteo/Hanoi/20260707T140000Z.json). JSON objects are
# returned inline; binary/CSV objects only get metadata back since a JSON
# response isn't a good fit for raw CSV content.
@app.get("/raw/{key:path}")
def get_raw_object(key: str):
    try:
        content = get_bytes(settings.raw_bucket, key)
    except ClientError:
        raise HTTPException(status_code=404, detail=f"object not found: {key}")

    if key.endswith(".json"):
        return JSONResponse(content=json.loads(content))
    return JSONResponse({"key": key, "size_bytes": len(content), "note": "binary/non-JSON object; only metadata returned"})


# Lists Parquet files in the "staging" bucket — data already normalized
# onto CANONICAL_COLUMNS (see common/config.py) but not yet enriched (no
# rolling averages / is_anomaly, which only exist in curated).
@app.get("/staging")
def list_staging(
    prefix: str = Query("", description="Key prefix filter, e.g. 'api/' or 'file/'"),
    limit: int = Query(100, ge=1, le=1000),
):
    return {
        "bucket": settings.staging_bucket,
        "objects": list_objects(settings.staging_bucket, prefix=prefix, limit=limit),
    }


# Reads ONE Parquet file from staging and returns a row sample as JSON,
# plus the file's true row count — Parquet is a binary format, so it can't
# be returned as-is like a JSON object; it has to be parsed with pandas
# first.
@app.get("/staging/{key:path}")
def get_staging_object(key: str, sample: int = Query(20, ge=1, le=1000)):
    try:
        raw_bytes = get_bytes(settings.staging_bucket, key)
    except ClientError:
        raise HTTPException(status_code=404, detail=f"object not found: {key}")

    try:
        df = pd.read_parquet(io.BytesIO(raw_bytes))
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"could not read parquet object: {exc}")

    return {
        "key": key,
        "row_count": len(df),
        "sample": df.head(sample).to_dict(orient="records"),
    }


# Queries the final, curated data in Postgres — the most "ready to use"
# zone, already carrying rolling_avg_temp_24h / rolling_avg_pm25_24h /
# is_anomaly from enrich_with_stats(). Supports filtering by city, time
# range (date_from/date_to), is_anomaly, and pagination (limit/offset).
@app.get("/curated")
def get_curated(
    city: Optional[str] = None,
    date_from: Optional[str] = Query(None, description="ISO timestamp lower bound on observed_at"),
    date_to: Optional[str] = Query(None, description="ISO timestamp upper bound on observed_at"),
    is_anomaly: Optional[bool] = None,
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    rows = db.query_curated(
        city=city,
        date_from=date_from,
        date_to=date_to,
        is_anomaly=is_anomaly,
        limit=limit,
        offset=offset,
    )
    return {"count": len(rows), "results": rows}


# Overview metrics across all 3 zones: object count + total size for raw
# and staging (bucket_stats(), read straight from MinIO), plus row count
# and recent pipeline runs for curated (db.curated_stats(), from the
# pipeline_runs table). Lets you see how full the lake is and whether the
# pipeline is running regularly, without opening the Airflow UI or MinIO console.
@app.get("/stats")
def get_stats():
    return {
        "raw": {settings.raw_bucket: bucket_stats(settings.raw_bucket)},
        "staging": {settings.staging_bucket: bucket_stats(settings.staging_bucket)},
        "curated": db.curated_stats(),
    }
