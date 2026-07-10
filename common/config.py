"""Central configuration for the weather/air-quality data lake.

Every value can be overridden via environment variables so the same code
runs unmodified inside Airflow containers, the API container, and locally.
"""
import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    # --- MinIO / S3 ---
    s3_endpoint_url: str = field(default_factory=lambda: _env("S3_ENDPOINT_URL", "http://minio:9000"))
    s3_access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", "minioadmin"))
    s3_secret_key: str = field(default_factory=lambda: _env("S3_SECRET_KEY", "minioadmin"))
    s3_region: str = field(default_factory=lambda: _env("S3_REGION", "us-east-1"))
    raw_bucket: str = field(default_factory=lambda: _env("RAW_BUCKET", "raw"))
    staging_bucket: str = field(default_factory=lambda: _env("STAGING_BUCKET", "staging"))

    # --- Postgres (curated zone) ---
    curated_db_host: str = field(default_factory=lambda: _env("CURATED_DB_HOST", "postgres"))
    curated_db_port: str = field(default_factory=lambda: _env("CURATED_DB_PORT", "5432"))
    curated_db_name: str = field(default_factory=lambda: _env("CURATED_DB_NAME", "curated"))
    curated_db_user: str = field(default_factory=lambda: _env("CURATED_DB_USER", "datalake"))
    curated_db_password: str = field(default_factory=lambda: _env("CURATED_DB_PASSWORD", "datalake"))

    # --- Open-Meteo API ---
    open_meteo_weather_url: str = field(
        default_factory=lambda: _env("OPEN_METEO_WEATHER_URL", "https://api.open-meteo.com/v1/forecast")
    )
    open_meteo_air_quality_url: str = field(
        default_factory=lambda: _env(
            "OPEN_METEO_AIR_QUALITY_URL", "https://air-quality-api.open-meteo.com/v1/air-quality"
        )
    )


settings = Settings()

# Fixed list of cities polled by the API DAG. Kept simple (module-level list)
CITIES = [
    {"city": "Paris", "country": "France", "latitude": 48.8566, "longitude": 2.3522},
    {"city": "Hanoi", "country": "Vietnam", "latitude": 21.0285, "longitude": 105.8542},
    {"city": "Ho Chi Minh City", "country": "Vietnam", "latitude": 10.7769, "longitude": 106.7009},
    {"city": "London", "country": "United Kingdom", "latitude": 51.5074, "longitude": -0.1278},
    {"city": "New York", "country": "United States", "latitude": 40.7128, "longitude": -74.0060},
    {"city": "Tokyo", "country": "Japan", "latitude": 35.6762, "longitude": 139.6503},
    {"city": "Berlin", "country": "Germany", "latitude": 52.5200, "longitude": 13.4050},
    {"city": "Sydney", "country": "Australia", "latitude": -33.8688, "longitude": 151.2093},
]

# CANONICAL_COLUMNS — the common schema to which both sources must be mapped.
CANONICAL_COLUMNS = [
    "city",
    "country",
    "latitude",
    "longitude",
    "observed_at",
    "temperature_c",
    "humidity_pct",
    "wind_speed_kmh",
    "pm2_5",
    "pm10",
    "co",
    "no2",
    "o3",
    "aqi",
    "source",
]
