"""Unit tests for common/schema.py and common/transforms.py.

These run against pure in-memory data (no live MinIO/Postgres required);
common.db.query_curated is monkeypatched wherever enrich_with_stats needs
"historical" curated rows.
"""
import pandas as pd
import pytest

from common.schema import SchemaValidationError, to_dataframe, validate_record
from common.transforms import enrich_with_stats, normalize_file_dataframe, normalize_open_meteo_batch


# --- schema.to_dataframe -----------------------------------------------------


def test_validate_record_requires_city_and_observed_at():
    with pytest.raises(SchemaValidationError):
        validate_record({"city": "Paris"})  # missing observed_at
    with pytest.raises(SchemaValidationError):
        validate_record({"observed_at": "2026-01-01T00:00:00Z"})  # missing city
    validate_record({"city": "Paris", "observed_at": "2026-01-01T00:00:00Z"})  # ok


def test_to_dataframe_drops_invalid_records_and_coerces_types():
    records = [
        {"city": "Paris", "observed_at": "2026-01-01T00:00:00Z", "temperature_c": "12.5"},
        {"city": None, "observed_at": "2026-01-01T00:00:00Z"},  # invalid: no city
        {"observed_at": "2026-01-01T00:00:00Z"},  # invalid: no city key at all
    ]
    df = to_dataframe(records)
    assert len(df) == 1
    assert df.iloc[0]["city"] == "Paris"
    assert df.iloc[0]["temperature_c"] == pytest.approx(12.5)


# --- normalize_open_meteo_batch ----------------------------------------------


def _open_meteo_raw(city="Paris", temp=20.0, pm25=8.0):
    return {
        "city": {"city": city, "country": "France", "latitude": 48.85, "longitude": 2.35},
        "weather": {
            "current": {
                "time": "2026-07-07T14:00",
                "temperature_2m": temp,
                "relative_humidity_2m": 55,
                "wind_speed_10m": 10.2,
            }
        },
        "air_quality": {
            "current": {
                "time": "2026-07-07T14:00",
                "pm2_5": pm25,
                "pm10": 12.1,
                "carbon_monoxide": 210.0,
                "nitrogen_dioxide": 15.2,
                "ozone": 45.0,
                "us_aqi": 32,
            }
        },
        "fetched_at": "20260707T140000Z",
    }


def test_normalize_open_meteo_batch_maps_fields():
    df = normalize_open_meteo_batch([_open_meteo_raw()])
    assert len(df) == 1
    row = df.iloc[0]
    assert row["city"] == "Paris"
    assert row["temperature_c"] == pytest.approx(20.0)
    assert row["pm2_5"] == pytest.approx(8.0)
    assert row["source"] == "api"


def test_normalize_open_meteo_batch_skips_malformed_entries():
    malformed = {"city": {"city": "Berlin"}}  # missing "weather"/"air_quality"
    df = normalize_open_meteo_batch([_open_meteo_raw(), malformed])
    assert len(df) == 1  # malformed entry skipped, valid one kept


# --- normalize_file_dataframe -------------------------------------------------


def test_normalize_file_dataframe_maps_kaggle_columns():
    raw_df = pd.DataFrame(
        [
            {
                "location_name": "Hanoi",
                "country": "Vietnam",
                "latitude": 21.03,
                "longitude": 105.85,
                "last_updated": "2026-07-07 14:00",
                "temperature_celsius": 30.5,
                "humidity": 70,
                "wind_kph": 8.0,
                "air_quality_PM2.5": 45.0,
                "air_quality_PM10": 60.0,
                "air_quality_Carbon_Monoxide": 300.0,
                "air_quality_Nitrogen_dioxide": 20.0,
                "air_quality_Ozone": 30.0,
                "air_quality_us-epa-index": 3,
            }
        ]
    )
    df = normalize_file_dataframe(raw_df)
    assert len(df) == 1
    row = df.iloc[0]
    assert row["city"] == "Hanoi"
    assert row["temperature_c"] == pytest.approx(30.5)
    assert row["pm2_5"] == pytest.approx(45.0)
    assert row["source"] == "file"


def test_normalize_file_dataframe_handles_missing_columns():
    raw_df = pd.DataFrame([{"location_name": "Hanoi", "last_updated": "2026-07-07 14:00"}])
    df = normalize_file_dataframe(raw_df)
    assert len(df) == 1
    assert pd.isna(df.iloc[0]["temperature_c"])


# --- enrich_with_stats ---------------------------------------------------------


def test_enrich_with_stats_cold_start_no_history(monkeypatch):
    monkeypatch.setattr("common.transforms.db.query_curated", lambda **kwargs: [])

    new_rows = pd.DataFrame(
        [{"city": "Paris", "observed_at": pd.Timestamp("2026-07-07T14:00:00Z"), "temperature_c": 20.0, "pm2_5": 8.0}]
    )
    enriched = enrich_with_stats(new_rows)

    assert len(enriched) == 1
    assert enriched.iloc[0]["rolling_avg_temp_24h"] == pytest.approx(20.0)
    assert enriched.iloc[0]["is_anomaly"] == False  # noqa: E712 (single point can't be an IQR outlier)


def test_enrich_with_stats_flags_outlier_against_history(monkeypatch):
    history = [
        {"city": "Paris", "observed_at": "2026-07-06T14:00:00Z", "temperature_c": 20.0, "pm2_5": 8.0},
        {"city": "Paris", "observed_at": "2026-07-06T15:00:00Z", "temperature_c": 21.0, "pm2_5": 9.0},
        {"city": "Paris", "observed_at": "2026-07-06T16:00:00Z", "temperature_c": 19.5, "pm2_5": 7.5},
        {"city": "Paris", "observed_at": "2026-07-06T17:00:00Z", "temperature_c": 20.5, "pm2_5": 8.5},
    ]
    monkeypatch.setattr("common.transforms.db.query_curated", lambda **kwargs: history)

    new_rows = pd.DataFrame(
        [
            {
                "city": "Paris",
                "observed_at": pd.Timestamp("2026-07-07T14:00:00Z"),
                "temperature_c": 45.0,  # way outside the historical range
                "pm2_5": 8.0,
            }
        ]
    )
    enriched = enrich_with_stats(new_rows)

    assert enriched.iloc[0]["is_anomaly"] == True  # noqa: E712
