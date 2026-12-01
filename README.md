# StreamFlow

An asynchronous data-ingestion backend: submit JSON batches or CSV files, get a job ID back immediately, and a background worker validates and stores the records.

## What it does

You POST a batch of records (JSON) or a CSV file to the API. The request is validated, a job is
created, and you get `202 Accepted` with a job ID right away. A separate worker process picks the
job off a Redis queue, validates rows, writes records to PostgreSQL in chunks, and tracks progress.
You poll `GET /v1/jobs/{id}` until it reaches a terminal status. Submissions are idempotent via an
`Idempotency-Key` header: sending the same payload twice returns the original job, sending a
different payload with the same key returns `409`. Transient failures (database or Redis
connection issues) are retried with exponential backoff; jobs that exhaust retries land on a
dead-letter list. Duplicate records are deduplicated on `(external_id, event_type)`.

## Tech stack

Python 3.12, FastAPI, Pydantic v2, SQLAlchemy 2.0 (async, asyncpg), Alembic, PostgreSQL 16,
Redis 7, structlog, Docker Compose, pytest.

## Architecture

```mermaid
flowchart LR
    C[client] -->|POST /v1/ingest/*| A[api - FastAPI]
    A -->|job row| P[(PostgreSQL)]
    A -->|claim idem key + enqueue job id| R[(Redis)]
    R -->|BRPOP sf:queue| W[worker]
    W -->|chunked upserts| P
    W -->|progress + state hash| R
    C -->|GET /v1/jobs, /records| A
    A -->|live state| R
    A -.fallback.-> P
```

The API writes the job row to Postgres (source of truth) and pushes the job ID onto `sf:queue`.
The worker pops jobs, upserts records in chunks, and mirrors status to a `job:{id}` hash in Redis.
Reads go to Redis first and fall back to Postgres if the key expired.

```mermaid
stateDiagram-v2
    queued --> processing
    processing --> completed
    processing --> completed_with_errors
    processing --> retrying
    retrying --> processing
    processing --> failed
    retrying --> failed
```

`completed_with_errors` means row-level validation failed for some rows (listed in `errors`);
the rest were saved. `failed` means a fatal error or `MAX_ATTEMPTS` exhausted, and the job ID is
pushed to `sf:dead`.

## Getting started

Requires Docker and Docker Compose.

```
git clone <repo>
cd streamflow
cp .env.example .env
docker compose up --build
```

API at http://localhost:8000, Swagger docs at http://localhost:8000/docs. Migrations run
automatically (one-shot `migrate` service) before the API and worker start.

## Try it

Submit a batch (requires an `Idempotency-Key` of 8-128 chars):

```
$ curl -s -X POST localhost:8000/v1/ingest/batch \
    -H "Idempotency-Key: demo-key-001" -H "Content-Type: application/json" \
    -d @sample_data/batch.json
{"job_id":"1c9a4d2e-...","status":"queued","total_records":3}
```

Send the exact same request again and you get the original job back with `Idempotent-Replay: true`:

```
$ curl -si -X POST localhost:8000/v1/ingest/batch \
    -H "Idempotency-Key: demo-key-001" -H "Content-Type: application/json" \
    -d @sample_data/batch.json | head -1
HTTP/1.1 200 OK
```

Upload a CSV (row-level validation happens in the worker, so bad rows are reported per job):

```
$ curl -s -X POST localhost:8000/v1/ingest/csv \
    -H "Idempotency-Key: demo-csv-001" -F "file=@sample_data/mixed_errors.csv;type=text/csv"
{"job_id":"5d8b...","status":"queued","total_records":null}
```

Poll the job (for the mixed-errors file it ends `completed_with_errors` with 2 bad rows):

```
$ curl -s localhost:8000/v1/jobs/5d8b...
{"job_id":"5d8b...","type":"csv","status":"completed_with_errors",
 "total_records":10,"processed_records":8,"failed_records":2,"attempts":1,
 "errors":[{"row":4,"field":"occurred_at","message":"..."},
           {"row":7,"field":"value","message":"..."}],
 "errors_truncated":false,"created_at":"...","started_at":"...","finished_at":"..."}
```

List jobs and records with pagination:

```
$ curl -s "localhost:8000/v1/jobs?status=completed&page=1&page_size=5"
$ curl -s "localhost:8000/v1/records?event_type=page_view&page=2&page_size=10"
```

Or run the whole flow with `make demo` (submits the sample files and polls to completion).

## API reference

| Method | Path | Purpose |
|---|---|---|
| POST | /v1/ingest/batch | submit a JSON batch, 202 + job id |
| POST | /v1/ingest/csv | upload a CSV, 202 + job id |
| GET | /v1/jobs | list jobs (filters: status, type; paginated) |
| GET | /v1/jobs/{job_id} | job status, counters, row errors |
| GET | /v1/records | list records (filters: job_id, event_type, occurred range) |
| GET | /healthz | liveness |
| GET | /readyz | readiness (checks Postgres + Redis) |

Full schemas at `/docs`. Errors always have the shape
`{"error": {"code": "...", "message": "...", "details": {}}}`.

## How it works (design notes)

- **202 + job ID**: ingestion of a large CSV can take a while, so the API only validates the
  envelope (size, content type, headers) and hands off the rest. The client polls or watches logs.
- **Idempotency**: the key is claimed in Redis with `SET NX EX`, holding `job_id:payload_hash`.
  A second request with the same key either replays (hash matches, `200`) or conflicts (`409`).
  Postgres backs this with a UNIQUE constraint on `jobs.idempotency_key`, so even if Redis loses
  the key, the insert collides and the request resolves the same way.
- **Redis for live state, Postgres as truth**: the worker mirrors counters to a `job:{id}` hash;
  reads hit Redis first and fall back to Postgres. If Redis is flushed, no jobs are lost.
- **Retries**: `OperationalError`, `InterfaceError`, `ConnectionError`, `TimeoutError`, and Redis
  connection errors are retryable with `min(60, 2 * 2**(n-1)) + jitter` seconds between attempts.
  Missing files and undecodable input fail immediately. Exhausted jobs go to `sf:dead`.
- **`ON CONFLICT DO NOTHING`**: a retried job re-inserts all rows; duplicates on
  `(external_id, event_type)` are skipped, so a retry can never double-write.

## Design decisions & trade-offs

- Custom Redis queue (`LPUSH`/`BRPOP` + delayed ZSET) instead of Celery or arq: fewer moving
  parts and no extra broker, but weaker delivery guarantees than a real broker with acks. At
  larger scale I would switch to Celery, arq, or SQS.
- Stuck-job recovery (jobs in `processing` for > 5 minutes) happens at worker startup, not on a
  timer. A dedicated watchdog would recover faster after a crash.
- CSV uploads are read fully into memory before saving (capped at 10 MB by `MAX_CSV_BYTES`).
  Truly streaming uploads would need spooling to disk during the request.
- Row errors are capped (100 returned, 200 stored) to keep job payloads bounded.
- Batch requests are atomic at the API edge: one invalid record rejects the whole request. CSV is
  per-row: bad rows become job errors, the rest are saved. This mirrors how the two formats are
  actually used.

## Running tests

```
make test
```

136 tests across three layers: unit (schemas, hashing, backoff, CSV parsing, job store),
API (endpoint contracts, error shape), integration (worker flow, retry, idempotency race).
Coverage: 94% (from the last run).

## Project structure

```
app/
  api/          route handlers (ingest, jobs, records, health)
  core/         domain errors, request-id middleware
  db/           async engine + session factory
  models/       SQLAlchemy models (Job, Record)
  schemas/      Pydantic request/response models
  services/     business logic (ingestion, idempotency, job store, csv, records)
  worker/       queue, processor, retry policy, entrypoint
alembic/        migrations
tests/          unit / api / integration
docker/         Dockerfile (one image, api + worker)
sample_data/    demo batch + CSVs
```

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| DATABASE_URL | postgresql+asyncpg://streamflow:streamflow@postgres:5432/streamflow | Postgres DSN |
| REDIS_URL | redis://redis:6379/0 | Redis DSN |
| LOG_LEVEL | INFO | log verbosity |
| LOG_JSON | true | JSON logs vs console |
| MAX_BATCH_SIZE | 1000 | max records per JSON batch |
| MAX_CSV_BYTES | 10485760 | max CSV upload size (10 MB) |
| UPLOAD_DIR | /data/uploads | shared volume for CSVs |
| IDEMPOTENCY_TTL_SECONDS | 86400 | Redis idempotency key TTL |
| JOB_STATE_TTL_SECONDS | 86400 | Redis job hash TTL after terminal state |
| WORKER_CHUNK_SIZE | 500 | rows per DB upsert |
| MAX_ATTEMPTS | 5 | total tries per job |
| RETRY_BASE_SECONDS | 2 | backoff base |
| RETRY_MAX_SECONDS | 60 | backoff cap |

## Limitations / future work

- No authentication (API keys would be the first thing to add).
- No rate limiting.
- Single Redis instance, no persistence config beyond defaults.
- No metrics endpoint.
- Dead-letter jobs need manual requeue (no replay endpoint yet).
- No CI pipeline.

## License

MIT, see [LICENSE](LICENSE).
