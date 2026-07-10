"""Postgres helpers for the curated zone, shared by Airflow and the API gateway."""
from datetime import datetime, timezone
from typing import Any, Optional

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from common.config import settings

_engine: Optional[Engine] = None


def get_engine() -> Engine:
    global _engine
    if _engine is None:
        url = (
            f"postgresql+psycopg2://{settings.curated_db_user}:{settings.curated_db_password}"
            f"@{settings.curated_db_host}:{settings.curated_db_port}/{settings.curated_db_name}"
        )
        _engine = create_engine(url, pool_pre_ping=True)
    return _engine


def health_check() -> bool:
    try:
        with get_engine().connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False


def upsert_curated_records(df: pd.DataFrame) -> int:
    """Append normalized+enriched rows into weather_air_quality_curated.

    Uses a plain append (city + observed_at + source form a natural key but
    duplicates are harmless for this analytical table) to keep the write
    path simple and robust.
    """
    if df.empty:
        return 0
    df = df.copy()
    df["ingested_at"] = datetime.now(timezone.utc)
    df.to_sql("weather_air_quality_curated", get_engine(), if_exists="append", index=False)
    return len(df)


def delete_source_records(source: str) -> None:
    """Remove all curated rows for a source before a full-snapshot reload.

    Used by the file-dataset DAG so re-triggering it doesn't accumulate
    duplicate rows on every run (the CSV is ingested as a full snapshot,
    not an incremental stream).
    """
    with get_engine().begin() as conn:
        conn.execute(text("DELETE FROM weather_air_quality_curated WHERE source = :source"), {"source": source})


def log_pipeline_run(source: str, rows_processed: int, status: str, message: str = "") -> None:
    with get_engine().begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO pipeline_runs (source, rows_processed, status, message, started_at)
                VALUES (:source, :rows_processed, :status, :message, :started_at)
                """
            ),
            {
                "source": source,
                "rows_processed": rows_processed,
                "status": status,
                "message": message,
                "started_at": datetime.now(timezone.utc),
            },
        )


def query_curated(
    city: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    is_anomaly: Optional[bool] = None,
    limit: int = 100,
    offset: int = 0,
) -> list[dict[str, Any]]:
    clauses = []
    params: dict[str, Any] = {"limit": limit, "offset": offset}

    if city:
        clauses.append("city = :city")
        params["city"] = city
    if date_from:
        clauses.append("observed_at >= :date_from")
        params["date_from"] = date_from
    if date_to:
        clauses.append("observed_at <= :date_to")
        params["date_to"] = date_to
    if is_anomaly is not None:
        clauses.append("is_anomaly = :is_anomaly")
        params["is_anomaly"] = is_anomaly

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    query = text(
        f"""
        SELECT * FROM weather_air_quality_curated
        {where_sql}
        ORDER BY observed_at DESC
        LIMIT :limit OFFSET :offset
        """
    )
    with get_engine().connect() as conn:
        rows = conn.execute(query, params).mappings().all()
    return [dict(row) for row in rows]


def curated_stats() -> dict[str, Any]:
    with get_engine().connect() as conn:
        row_count = conn.execute(text("SELECT count(*) FROM weather_air_quality_curated")).scalar()
        per_source = conn.execute(
            text(
                """
                SELECT source, count(*) AS rows, max(ingested_at) AS last_ingested_at
                FROM weather_air_quality_curated
                GROUP BY source
                """
            )
        ).mappings().all()
        recent_runs = conn.execute(
            text(
                """
                SELECT source, rows_processed, status, started_at
                FROM pipeline_runs
                ORDER BY started_at DESC
                LIMIT 10
                """
            )
        ).mappings().all()
    return {
        "row_count": row_count,
        "per_source": [dict(r) for r in per_source],
        "recent_pipeline_runs": [dict(r) for r in recent_runs],
    }
