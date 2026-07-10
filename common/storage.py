"""MinIO (S3-compatible) helpers shared by the Airflow DAGs and the API gateway.

All raw/staging object access goes through this module so there is exactly
one code path talking to the object store.
"""
import io
import json
from datetime import datetime, timezone
from typing import Any

import boto3
import pandas as pd
from botocore.client import Config
from botocore.exceptions import ClientError

from common.config import settings

_client = None


def get_s3_client():
    global _client
    if _client is None:
        _client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
            region_name=settings.s3_region,
            config=Config(signature_version="s3v4"),
        )
    return _client


def ensure_buckets() -> None:
    """Create the raw/staging buckets if they don't exist yet. Idempotent."""
    client = get_s3_client()
    for bucket in (settings.raw_bucket, settings.staging_bucket):
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError:
            client.create_bucket(Bucket=bucket)


def put_json(bucket: str, key: str, data: dict) -> None:
    body = json.dumps(data, default=str).encode("utf-8")
    get_s3_client().put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")


def put_bytes(bucket: str, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
    get_s3_client().put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type)


def get_bytes(bucket: str, key: str) -> bytes:
    response = get_s3_client().get_object(Bucket=bucket, Key=key)
    return response["Body"].read()


def get_json(bucket: str, key: str) -> dict:
    return json.loads(get_bytes(bucket, key))


def object_exists(bucket: str, key: str) -> bool:
    try:
        get_s3_client().head_object(Bucket=bucket, Key=key)
        return True
    except ClientError:
        return False


def list_objects(bucket: str, prefix: str = "", limit: int = 100) -> list[dict[str, Any]]:
    client = get_s3_client()
    paginator = client.get_paginator("list_objects_v2")
    results: list[dict[str, Any]] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            results.append(
                {
                    "key": obj["Key"],
                    "size_bytes": obj["Size"],
                    "last_modified": obj["LastModified"].isoformat(),
                }
            )
            if len(results) >= limit:
                return results
    return results


def bucket_stats(bucket: str) -> dict[str, Any]:
    """Total object count and byte size for a bucket (used by /stats)."""
    client = get_s3_client()
    paginator = client.get_paginator("list_objects_v2")
    count = 0
    total_bytes = 0
    last_modified = None
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            count += 1
            total_bytes += obj["Size"]
            if last_modified is None or obj["LastModified"] > last_modified:
                last_modified = obj["LastModified"]
    return {
        "object_count": count,
        "total_bytes": total_bytes,
        "last_modified": last_modified.isoformat() if last_modified else None,
    }


def write_parquet(bucket: str, key: str, df: pd.DataFrame) -> None:
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    put_bytes(bucket, key, buf.getvalue(), content_type="application/octet-stream")


def read_parquet(bucket: str, key: str) -> pd.DataFrame:
    buf = io.BytesIO(get_bytes(bucket, key))
    return pd.read_parquet(buf)


def append_parquet(bucket: str, key: str, df: pd.DataFrame) -> None:
    """Append rows to an existing staging Parquet object, creating it if absent."""
    if object_exists(bucket, key):
        existing = read_parquet(bucket, key)
        df = pd.concat([existing, df], ignore_index=True)
    write_parquet(bucket, key, df)


def utc_now_compact() -> str:
    """Timestamp suffix used in raw object keys, e.g. 20260707T142301Z."""
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
