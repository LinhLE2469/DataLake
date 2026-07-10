-- Curated zone schema: final, query-ready weather/air-quality data plus
-- a log of every pipeline run (powers the /stats endpoint).
CREATE TABLE IF NOT EXISTS weather_air_quality_curated (
    id                     BIGSERIAL PRIMARY KEY,
    city                   TEXT NOT NULL,
    country                TEXT,
    latitude               DOUBLE PRECISION,
    longitude              DOUBLE PRECISION,
    observed_at            TIMESTAMPTZ NOT NULL,
    temperature_c          DOUBLE PRECISION,
    humidity_pct           DOUBLE PRECISION,
    wind_speed_kmh         DOUBLE PRECISION,
    pm2_5                  DOUBLE PRECISION,
    pm10                   DOUBLE PRECISION,
    co                     DOUBLE PRECISION,
    no2                    DOUBLE PRECISION,
    o3                     DOUBLE PRECISION,
    aqi                    DOUBLE PRECISION,
    source                 TEXT NOT NULL,
    rolling_avg_temp_24h   DOUBLE PRECISION,
    rolling_avg_pm25_24h   DOUBLE PRECISION,
    is_anomaly             BOOLEAN DEFAULT FALSE,
    ingested_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_curated_city ON weather_air_quality_curated (city);
CREATE INDEX IF NOT EXISTS idx_curated_observed_at ON weather_air_quality_curated (observed_at);
CREATE INDEX IF NOT EXISTS idx_curated_is_anomaly ON weather_air_quality_curated (is_anomaly);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id                BIGSERIAL PRIMARY KEY,
    source            TEXT NOT NULL,
    rows_processed    INTEGER NOT NULL,
    status            TEXT NOT NULL,
    message           TEXT,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started_at ON pipeline_runs (started_at);
