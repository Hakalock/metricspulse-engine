# metricspulse-engine

Asynchronous telemetry and sales batch ingestion service built with Python 3.12, FastAPI, SQLAlchemy 2.0 Async (`aiomysql`), NumPy, Alembic, and MySQL 8.

The service accepts high-volume metric batches with strict schema validation and idempotent storage, then serves statistical summaries, time-window aggregations, and anomaly detection over stored series without blocking the asyncio event loop.

## Architecture

The codebase separates HTTP transport, database access, and numerical computation into independent modules:

```text
app/
  api/v1/          FastAPI routers and HTTP validation/error mapping
  core/            Pydantic Settings, structured JSON logging, async SQLAlchemy pool
  engine/          Pure NumPy statistical and anomaly routines (no FastAPI/ORM imports)
  models/          SQLAlchemy 2.0 ORM definitions (IngestionBatch, MetricEvent)
  repositories/    Async MySQL queries and chunked bulk inserts
  schemas/         Pydantic v2 request/response contracts
  services/        Use-case orchestration and conditional threadpool offloading
alembic/           Async Alembic migration environment and versioned migrations
scripts/           Concurrent httpx/asyncio load benchmark
tests/             Unit tests for app/engine and async integration tests against MySQL 8
```

### Key Design Decisions

- **Event-loop protection via thresholded offload**: `AnalyticsService` executes small NumPy arrays inline to avoid thread-dispatch overhead, and offloads computations to a worker thread (`asyncio.to_thread`) once the sample count reaches `COMPUTE_OFFLOAD_THRESHOLD`. Each analytics response includes an `offloaded` boolean and `compute_ms` timing for observability.
- **Vectorized numerical kernels**: `app/engine/stats.py` and `app/engine/anomalies.py` avoid Python-level loops over samples. Percentiles (`p50`, `p95`, `p99`) are evaluated in a single `np.percentile` call, moving averages use O(n) cumulative sums (`np.cumsum`), time bucketing relies on `np.unique` and `reduceat`, and Z-score/IQR anomaly masks use vectorized NumPy comparisons.
- **Two-level idempotent ingestion**: Replaying a request with an already-recorded `batch_id` short-circuits and returns the stored batch summary with HTTP `200` and `"replayed": true`. Across distinct batches, duplicate `event_id` values are deduplicated in memory within the payload and skipped atomically in MySQL via chunked `INSERT IGNORE` against the unique `event_id` constraint.
- **Covering composite indexes in MySQL 8**: Migration `0002_analytics_covering_index` creates `(metric_name, recorded_at, value)` and `(source, metric_name, recorded_at, value)` indexes so analytics queries selecting `(recorded_at, value)` ordered by `recorded_at ASC` execute as index-only scans (`Using where; Using index` in `EXPLAIN`) without clustered table lookups.

## Local Setup

### Prerequisites

- Python 3.12+
- Docker with Docker Compose

### 1. Configure environment and start MySQL 8

```bash
cp .env.example .env
docker compose up -d --wait
```

### 2. Install dependencies and apply migrations

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
alembic upgrade head
```

### 3. Run the API server

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

Interactive OpenAPI documentation is available at `http://127.0.0.1:8000/docs`.

## Environment Variables

All defaults are documented in `.env.example`:

| Variable | Default | Description |
| --- | --- | --- |
| `APP_NAME` | `metricspulse-engine` | Service name used in OpenAPI metadata |
| `APP_ENV` | `development` | Runtime environment identifier |
| `LOG_LEVEL` | `INFO` | Root JSON logger level |
| `API_V1_PREFIX` | `/api/v1` | URL prefix for versioned endpoints |
| `HOST` | `0.0.0.0` | Uvicorn bind host |
| `PORT` | `8000` | Uvicorn bind port |
| `MYSQL_HOST` | `127.0.0.1` | MySQL server host |
| `MYSQL_PORT` | `3306` | MySQL server port |
| `MYSQL_USER` | `metricspulse` | MySQL user |
| `MYSQL_PASSWORD` | `metricspulse_dev` | MySQL password |
| `MYSQL_DATABASE` | `metricspulse` | Target MySQL schema |
| `DB_POOL_SIZE` | `15` | SQLAlchemy async connection pool size |
| `DB_MAX_OVERFLOW` | `25` | Additional burst connections above pool size |
| `DB_POOL_RECYCLE` | `1800` | Connection recycle interval in seconds |
| `DB_ECHO` | `false` | Log SQL statements when `true` |
| `MAX_BATCH_SIZE` | `5000` | Maximum events accepted per batch request |
| `DB_INSERT_CHUNK_SIZE` | `1000` | Row chunk size per `INSERT IGNORE` statement |
| `COMPUTE_OFFLOAD_THRESHOLD` | `5000` | Sample count at which NumPy work offloads to a worker thread |

## API Endpoints

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/api/v1/health` | Service and MySQL connectivity check |
| `POST` | `/api/v1/ingest/batch` | Validate and insert a batch of metric events idempotently |
| `GET` | `/api/v1/ingest/batches/{batch_id}` | Retrieve ingestion counters for a batch |
| `GET` | `/api/v1/ingest/events` | Paginated event listing with metric, source, batch, and time filters |
| `GET` | `/api/v1/analytics/summary` | Summary statistics (`mean`, `std`, `min`, `max`, `p50`, `p95`, `p99`) and trailing moving average |
| `GET` | `/api/v1/analytics/windows` | Fixed-interval time-bucket aggregations (`bucket_seconds`) |
| `GET` | `/api/v1/analytics/anomalies` | Vectorized anomaly detection via `zscore`, `iqr`, or `both` |

### `curl` Examples

Health check:

```bash
curl -s http://127.0.0.1:8000/api/v1/health | jq
```

Ingest a batch:

```bash
curl -s -X POST http://127.0.0.1:8000/api/v1/ingest/batch \
  -H "Content-Type: application/json" \
  -d '{
    "batch_id": "checkout-20261222-001",
    "source": "checkout-api",
    "events": [
      {
        "event_id": "evt-001",
        "source": "checkout-api",
        "metric_name": "order_total",
        "value": 84.50,
        "unit": "USD",
        "tags": {"region": "us-east"},
        "recorded_at": "2026-12-22T14:00:00Z"
      },
      {
        "event_id": "evt-002",
        "source": "checkout-api",
        "metric_name": "order_total",
        "value": 92.10,
        "unit": "USD",
        "tags": {"region": "us-east"},
        "recorded_at": "2026-12-22T14:00:30Z"
      },
      {
        "event_id": "evt-003",
        "source": "checkout-api",
        "metric_name": "order_total",
        "value": 640.00,
        "unit": "USD",
        "tags": {"region": "us-east"},
        "recorded_at": "2026-12-22T14:01:00Z"
      }
    ]
  }' | jq
```

Query summary statistics with a 25-point trailing moving average:

```bash
curl -s "http://127.0.0.1:8000/api/v1/analytics/summary?metric_name=order_total&moving_average_window=25" | jq
```

Query 5-minute time windows:

```bash
curl -s "http://127.0.0.1:8000/api/v1/analytics/windows?metric_name=order_total&bucket_seconds=300" | jq
```

Run combined Z-score and IQR anomaly detection:

```bash
curl -s "http://127.0.0.1:8000/api/v1/analytics/anomalies?metric_name=order_total&method=both&zscore_threshold=3.0&iqr_multiplier=1.5" | jq
```

## Testing and Quality Checks

```bash
ruff check .
ruff format --check .
pytest -v
```

Unit tests under `tests/unit/` validate `app/engine/` independently without a database. Integration tests under `tests/integration/` exercise all FastAPI endpoints against MySQL 8.

## Load Benchmark

Run the reproducible concurrent load test against a running server and MySQL 8 instance:

```bash
python scripts/load_benchmark.py \
  --base-url http://127.0.0.1:8000 \
  --concurrency 16 \
  --batches 80 \
  --batch-size 500 \
  --analytics-requests 60
```

### Measured Results

Measured locally on macOS (Apple Silicon) against a single Uvicorn worker (`--log-level warning`) and `mysql:8.0` running in Docker (2 vCPU, 4 GB RAM), ingesting 40,000 events followed by 60 concurrent full-series analytics queries (`summary`, `windows`, and `anomalies` over all 40,000 points):

| Phase | Succeeded | Throughput (req/s) | Throughput (events/s) | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| `ingest_batch` (80 x 500 events) | 80/80 | 18.35 | 9,173 | 818.54 | 1,218.75 | 1,373.01 |
| `analytics_mixed` (40k-row scans) | 60/60 | 4.24 | - | 3,530.13 | 4,556.44 | 4,629.04 |

All 60 analytics requests exceeded `COMPUTE_OFFLOAD_THRESHOLD` (5,000 samples) and executed off the event loop (`60/60` offloaded), ingesting 40,000 events in 4.36 seconds total.
