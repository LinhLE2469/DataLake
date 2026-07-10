"""Canonical weather/air-quality record schema.

Both data sources (the Open-Meteo API and the Kaggle CSV file) are mapped
onto this same schema during raw -> staging, so downstream transforms and
the API gateway never need to know which source a row came from.
"""
from dataclasses import dataclass, fields
from typing import Any, Optional

import pandas as pd

from common.config import CANONICAL_COLUMNS


@dataclass
class WeatherRecord:
    city: str
    country: Optional[str]
    latitude: Optional[float]
    longitude: Optional[float]
    observed_at: str  # ISO 8601 timestamp
    temperature_c: Optional[float] = None
    humidity_pct: Optional[float] = None
    wind_speed_kmh: Optional[float] = None
    pm2_5: Optional[float] = None
    pm10: Optional[float] = None
    co: Optional[float] = None
    no2: Optional[float] = None
    o3: Optional[float] = None
    aqi: Optional[float] = None
    source: str = "unknown"

    @classmethod
    def field_names(cls) -> list[str]:
        return [f.name for f in fields(cls)]


class SchemaValidationError(ValueError):
    """Raised when a raw record is missing required identifying fields."""


REQUIRED_FIELDS = ("city", "observed_at")


def validate_record(record: dict[str, Any]) -> None:
    missing = [f for f in REQUIRED_FIELDS if not record.get(f)]
    if missing:
        raise SchemaValidationError(f"record missing required field(s): {missing}")


def to_dataframe(records: list[dict[str, Any]]) -> pd.DataFrame:
    """Build a canonical-schema DataFrame from a list of raw dicts.

    Invalid records (missing city/observed_at) are dropped rather than
    failing the whole batch; callers should log how many were dropped.
    """
    valid_records = []
    for record in records:
        try:
            validate_record(record)
        except SchemaValidationError:
            continue
        clean = {col: record.get(col) for col in CANONICAL_COLUMNS}
        valid_records.append(clean)

    df = pd.DataFrame(valid_records, columns=CANONICAL_COLUMNS)
    if not df.empty:
        df["observed_at"] = pd.to_datetime(df["observed_at"], utc=True, errors="coerce")
        numeric_cols = [
            "latitude",
            "longitude",
            "temperature_c",
            "humidity_pct",
            "wind_speed_kmh",
            "pm2_5",
            "pm10",
            "co",
            "no2",
            "o3",
            "aqi",
        ]
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df
