# Weather & Air Quality Data Lake

For this project, I implemented a data lake with the three classic layers—raw → staging → curated—to store weather and air quality data.

The pipeline is fed by two quite different data sources:

* a public API queried every hour (Open-Meteo);
* a CSV dataset downloaded from Kaggle (Global Weather Repository), which is imported manually.

The idea was to process both sources through the same Airflow pipeline and the same transformation logic, so that they both end up in a single curated table, which is then exposed through a FastAPI API.

## Architecture

```
                    ┌─────────────────────┐         ┌──────────────────────────┐
  Open-Meteo API ──▶│  ingest_api_weather │         │                          │
  (hourly poll)     │  (Airflow DAG)      │──┐      │                          │
                    └─────────────────────┘  │      │      FastAPI Gateway     │
                                              ▼      │  /raw /staging /curated  │
                    ┌─────────────────────┐  RAW     │      /health /stats     │
  Kaggle CSV       │ ingest_file_dataset  │  (MinIO) │                          │
  (manual trigger) │  (Airflow DAG)       │──┘      └────────────┬─────────────┘
                    └─────────────────────┘                       │
                                                                   │ reads
        raw (MinIO, as-ingested) ──▶ staging (MinIO, Parquet) ──▶ curated (Postgres)
```
<img width="664" height="349" alt="Screenshot 2026-07-10 at 11 24 29" src="https://github.com/user-attachments/assets/64def38b-172f-4839-af65-a7fb862a3a1b" />

- **Raw** — MinIO (S3-compatible) bucket `raw`. Objects stored exactly as ingested: one JSON file per city per API poll, and the Kaggle CSV dropped whole.
- **Staging** — MinIO bucket `staging`. Both sources normalized onto the same canonical schema (city, country, lat/lon, `observed_at`, temperature, humidity, wind, PM2.5/PM10/CO/NO2/O3, AQI, source) and stored as Parquet.
- **Curated** — Postgres table `weather_air_quality_curated`. Staging columns plus `rolling_avg_temp_24h`, `rolling_avg_pm25_24h`, and an IQR-based `is_anomaly` flag computed per city against that city's history. A `pipeline_runs` table logs every DAG run for `/stats`.

Both DAGs share the exact same normalization/enrichment code (`common/transforms.py`), so the two independently-shaped sources converge onto one consistent curated table instead of duplicating transform logic per source.

## Repository layout

```
common/            shared package used by both Airflow and the API: config, MinIO helpers,
                    Postgres helpers, canonical schema, raw→staging→curated transforms
airflow/dags/       ingest_api_weather.py (hourly), ingest_file_dataset.py (manual)
api/                FastAPI gateway (main.py)
sql/                curated DB bootstrap + schema DDL
tests/               unit tests for schema validation + transforms (no live services needed)
```

## Prerequisites

- Docker + Docker Compose
- The Kaggle ["Global Weather Repository"](https://www.kaggle.com/datasets/nelgiriyewithana/global-weather-repository) CSV, downloaded manually (see Setup step 2)
- Python 3.11+ locally if you want to run the test suite outside Docker

## Setup

1. **Configure environment**
   ```bash
   cp .env.example .env
   ```
   The defaults work out of the box for local use; change credentials if you plan to expose any of this beyond your machine.

2. **Get the file dataset** (once, manually — no script needed)
   - Download the CSV from the [Kaggle dataset page](https://www.kaggle.com/datasets/nelgiriyewithana/global-weather-repository) (Download button, requires a free Kaggle account).
   - Unzip it and place the `.csv` file directly in `data/sample/`.
   - `data/sample/` is bind-mounted into the Airflow containers, so any `.csv` dropped there is picked up automatically the next time `ingest_file_dataset` runs — no need to rename it or restart anything.

3. **Bring the stack up**
   ```bash
   docker compose up -d --build
   ```
   This starts MinIO, Postgres (with both the `airflow` metadata DB and the `curated` app DB provisioned automatically via `sql/00_create_curated_db.sql`), the Airflow webserver + scheduler, and the API gateway.

4. **Check everything is healthy**
   ```bash
   curl localhost:8000/health
   ```

## Running the pipeline

- Airflow UI: [http://localhost:8080](http://localhost:8080) (user/pass: `admin` / `admin`, or whatever you set in `.env`)
- Unpause and trigger `ingest_api_weather` — it also runs automatically every hour once unpaused.
- Trigger `ingest_file_dataset` manually (it has no schedule) once you've downloaded the CSV in step 2.
- MinIO console: [http://localhost:9001](http://localhost:9001) (`minioadmin` / `minioadmin`) to browse the `raw` and `staging` buckets directly.

## API Gateway

| Endpoint | Description |
|---|---|
| `GET /health` | Checks MinIO and Postgres connectivity |
| `GET /raw?prefix=&limit=` | Lists raw bucket objects |
| `GET /raw/{key}` | Fetches one raw object (JSON returned inline; other types return metadata) |
| `GET /staging?prefix=&limit=` | Lists staging Parquet objects |
| `GET /staging/{key}?sample=20` | Returns row count + a sample of rows from a staging Parquet file |
| `GET /curated?city=&date_from=&date_to=&is_anomaly=&limit=&offset=` | Queries the curated table |
| `GET /stats` | Object counts/bytes for raw & staging buckets, row counts and recent pipeline runs for curated |

Example:
```bash
curl "localhost:8000/curated?city=Hanoi&is_anomaly=true&limit=10"
curl localhost:8000/stats
```

## Design choices

- **MinIO for raw** — satisfies the assignment's S3/Elasticsearch constraint while running entirely locally, no AWS account needed.
- **Parquet for staging** — columnar, typed, and directly loadable by pandas/Postgres without a schema-on-read step every time.
- **Postgres for curated** — the zone the API queries most (filters, pagination), so a real query engine is worth the setup versus scanning files.
- **Shared `common/transforms.py`** — the file-based DAG and the API-based DAG call the exact same `normalize_*` + `enrich_with_stats` functions, so anomaly detection and schema handling behave identically regardless of source. This is also what `tests/test_transforms.py` exercises directly, without needing live MinIO/Postgres.
- **IQR-based anomaly flag over a trained model** — chosen for the standard level to keep the ML footprint simple, explainable, and fast to compute at ingestion time; `rolling_avg_temp_24h`/`rolling_avg_pm25_24h` are computed the same way, pulling prior curated history per city so even a single new row gets a meaningful comparison baseline.
- **File DAG uses delete-then-reload semantics** (`db.delete_source_records("file")`) rather than blind append, since the CSV is ingested as a full snapshot — this keeps re-triggering the DAG idempotent instead of accumulating duplicate rows.
- **Error handling** — a single city's API failure doesn't fail the whole hourly batch (logged and skipped); malformed raw records are dropped during normalization rather than crashing the DAG; every staging→curated step logs to `pipeline_runs` on both success and failure.

## Running tests

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest tests/ -v
```

These test schema validation, both sources' normalization logic, and the rolling-average/anomaly-flag enrichment (with `common.db` mocked out — no live Postgres required).

## Known limitations

- The city list for the API DAG is a fixed set in `common/config.py` (not user-configurable via the API) — intentional for the standard-level scope.
- Anomaly bounds are cold-start-inert: a city needs a few historical readings before the IQR bounds become meaningful.

