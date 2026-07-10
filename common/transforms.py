"""Raw -> staging -> curated transformation logic shared by both Airflow DAGs.

Keeping this logic in one place (instead of duplicating it per-DAG) is what
lets the API-sourced and file-sourced pipelines converge onto the exact same
curated table and the exact same anomaly-detection behaviour.
"""
import logging
from typing import Any

import pandas as pd

from common import db
from common.schema import to_dataframe

logger = logging.getLogger(__name__)

# --- Open-Meteo (API source) -------------------------------------------------

# Kaggle "Global Weather Repository" -> canonical column mapping.
FILE_DATASET_COLUMN_MAP = {
    "location_name": "city",
    "country": "country",
    "latitude": "latitude",
    "longitude": "longitude",
    "last_updated": "observed_at",
    "temperature_celsius": "temperature_c",
    "humidity": "humidity_pct",
    "wind_kph": "wind_speed_kmh",
    "air_quality_PM2.5": "pm2_5",
    "air_quality_PM10": "pm10",
    "air_quality_Carbon_Monoxide": "co",
    "air_quality_Nitrogen_dioxide": "no2",
    "air_quality_Ozone": "o3",
    "air_quality_us-epa-index": "aqi",
}


def normalize_open_meteo_batch(raw_objects: list[dict[str, Any]]) -> pd.DataFrame:
    """Map a list of raw {city, weather, air_quality, fetched_at} bundles to canonical rows.

    Malformed entries (missing the expected nested keys) are logged and
    skipped rather than aborting the whole batch.
    """
    records = []
    skipped = 0
    for raw in raw_objects:
        try:
            city_meta = raw["city"]
            weather_current = raw["weather"].get("current", {})
            aq_current = raw.get("air_quality", {}).get("current", {})
            observed_at = weather_current.get("time") or aq_current.get("time")
            records.append(
                {
                    "city": city_meta["city"],
                    "country": city_meta.get("country"),
                    "latitude": city_meta.get("latitude"),
                    "longitude": city_meta.get("longitude"),
                    "observed_at": observed_at,
                    "temperature_c": weather_current.get("temperature_2m"),
                    "humidity_pct": weather_current.get("relative_humidity_2m"),
                    "wind_speed_kmh": weather_current.get("wind_speed_10m"),
                    "pm2_5": aq_current.get("pm2_5"),
                    "pm10": aq_current.get("pm10"),
                    "co": aq_current.get("carbon_monoxide"),
                    "no2": aq_current.get("nitrogen_dioxide"),
                    "o3": aq_current.get("ozone"),
                    "aqi": aq_current.get("us_aqi"),
                    "source": "api",
                }
            )
        except (KeyError, TypeError) as exc:
            skipped += 1
            logger.warning("Skipping malformed Open-Meteo raw object: %s", exc)
    if skipped:
        logger.warning("normalize_open_meteo_batch: skipped %d malformed record(s)", skipped)
    return to_dataframe(records)


def normalize_file_dataframe(raw_df: pd.DataFrame) -> pd.DataFrame:
    """Map the Kaggle 'Global Weather Repository' CSV onto the canonical schema."""
    available = {src: dst for src, dst in FILE_DATASET_COLUMN_MAP.items() if src in raw_df.columns}
    missing = set(FILE_DATASET_COLUMN_MAP) - set(available)
    if missing:
        logger.warning("normalize_file_dataframe: source columns not found and left null: %s", missing)

    mapped = raw_df.rename(columns=available)
    for dst in FILE_DATASET_COLUMN_MAP.values():
        if dst not in mapped.columns:
            mapped[dst] = None
    mapped["source"] = "file"
    return to_dataframe(mapped.to_dict("records"))


# --- staging -> curated enrichment (shared by both sources) -----------------


def _iqr_bounds(series: pd.Series) -> tuple[float, float]:
    q1, q3 = series.quantile(0.25), series.quantile(0.75)
    iqr = q3 - q1
    return q1 - 1.5 * iqr, q3 + 1.5 * iqr


def enrich_with_stats(new_rows: pd.DataFrame) -> pd.DataFrame:
    """Compute rolling 24h averages and an IQR-based anomaly flag per city.

    Historical context is pulled from the curated table itself so even a
    single-row batch (e.g. one hourly API poll) gets a meaningful rolling
    average and anomaly bound based on that city's past readings. With no
    prior history, bounds collapse to the batch's own values and the
    anomaly flag is effectively inert until enough data accumulates.
    """
    if new_rows.empty:
        return new_rows.assign(rolling_avg_temp_24h=pd.Series(dtype=float), rolling_avg_pm25_24h=pd.Series(dtype=float), is_anomaly=pd.Series(dtype=bool))

    enriched_parts = []
    for city, group in new_rows.groupby("city"):
        group = group.copy()
        group["_is_new"] = True

        history_records = db.query_curated(city=city, limit=500)
        hist_df = pd.DataFrame(history_records)
        if not hist_df.empty:
            hist_df = hist_df[["city", "observed_at", "temperature_c", "pm2_5"]].copy()
            hist_df["_is_new"] = False

        combined = pd.concat([hist_df, group], ignore_index=True) if not hist_df.empty else group.copy()
        combined["observed_at"] = pd.to_datetime(combined["observed_at"], utc=True)
        combined = combined.sort_values("observed_at").set_index("observed_at")

        combined["rolling_avg_temp_24h"] = combined["temperature_c"].rolling("24h", min_periods=1).mean()
        combined["rolling_avg_pm25_24h"] = combined["pm2_5"].rolling("24h", min_periods=1).mean()

        temp_low, temp_high = _iqr_bounds(combined["temperature_c"].dropna())
        pm25_low, pm25_high = _iqr_bounds(combined["pm2_5"].dropna())

        combined["is_anomaly"] = (
            ~combined["temperature_c"].between(temp_low, temp_high)
            | ~combined["pm2_5"].between(pm25_low, pm25_high)
        ).fillna(False)

        combined = combined.reset_index()
        new_only = combined[combined["_is_new"]].drop(columns=["_is_new"])
        enriched_parts.append(
            new_only[["city", "observed_at", "rolling_avg_temp_24h", "rolling_avg_pm25_24h", "is_anomaly"]]
        )

    stats_df = pd.concat(enriched_parts, ignore_index=True) if enriched_parts else pd.DataFrame()
    result = new_rows.merge(stats_df, on=["city", "observed_at"], how="left") if not stats_df.empty else new_rows.assign(
        rolling_avg_temp_24h=None, rolling_avg_pm25_24h=None, is_anomaly=False
    )
    result["is_anomaly"] = result["is_anomaly"].fillna(False)
    return result
