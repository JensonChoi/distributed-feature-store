# Distributed Feature Store

A local-first feature store that keeps historical training data and low-latency serving data
consistent across batch and streaming workflows. It uses Delta Lake on MinIO, DuckDB for
point-in-time joins, Redis for online reads, Redpanda for streaming updates, and Postgres for
the registry and durable jobs.

## What it demonstrates

- Immutable, semantic feature versions and pinned feature services.
- Point-in-time correct historical joins with TTL handling and deterministic ties.
- Inline and durable historical retrieval with streamed Parquet results.
- Leased, resumable jobs with heartbeats, fenced completion, and bounded retries.
- Watermark-driven incremental materialization with late-arrival lookback and coalescing.
- Immutable data quality contracts with reject, quarantine, and report handling.
- Idempotent, out-of-order-safe online updates and durable offline stream ingestion.
- One typed contract across the Python SDK, CLI, and REST API.

## Quickstart

Requirements: Docker with Compose and `uv` for local development.

```bash
cp .env.example .env
docker compose up --build -d
uv sync --extra dev
uv run feature-store demo
uv run feature-store jobs
# After the backfill succeeds:
uv run feature-store demo-stream
```

The API documentation is available at <http://localhost:8000/docs>, MinIO at
<http://localhost:9001>, Prometheus at <http://localhost:9090>, and the provisioned Grafana
dashboard at <http://localhost:3000> (local admin credentials: `admin`/`admin`). Metrics are
served by the API at `:8000/metrics`, the worker at `:9101/metrics`, and the stream consumer at
`:9102/metrics`.

## Data flow

```text
batch source ──> job worker ──> Delta/Parquet on MinIO ──> DuckDB PIT join
                                      │
                                      └──> materialize ──> Redis

feature producer ──> Redpanda ──> stream consumer ──> Redis
                                         │
                                         └──> durable staging job ──> Delta

SDK / CLI ──> FastAPI ──> Postgres registry + jobs
```

Feature views have exact `name@major.minor.patch` identities. Historical queries and feature
services must pin exact feature references such as
`account_transaction_features@1.0.0:txn_count_1h`. Applying a changed definition under an
existing identity returns a conflict.

## Data quality contracts

Features may declare semantic constraints in a nested `quality` block: `nullable` (default
`true`), inclusive numeric `minimum`/`maximum`, type-compatible `accepted_values`, batch-chunk
`unique`, and `max_age_seconds`. A feature view selects `reject`, `quarantine`, or `report` with
`quality_policy`; an omitted policy behaves as `reject`. Contracts are immutable specification
fields, so changing one requires a new feature-view version.

Batch quality runs after SQL transformation and physical schema checks. Reject mode fails the
chunk before its view write, quarantine mode writes annotated invalid rows to a versioned Delta
location and continues with valid rows, and report mode writes every row. Backfill job results
contain cumulative evaluated, valid, invalid, and quarantined counts plus bounded counts by
constraint. Streaming evaluates the same contracts before its durable ledger and online/offline
writes. Rejected messages are committed without payload retention, quarantined messages use the
configured dead-letter topic, and report mode continues through the replay-safe pipeline.

## Registry validation and planning

Validate references against both the manifest and the objects already stored by the service,
then inspect the same preflight result before applying it:

```bash
uv run feature-store registry validate examples/fraud/registry.yaml
uv run feature-store registry plan examples/fraud/registry.yaml
uv run feature-store registry apply examples/fraud/registry.yaml
uv run feature-store registry list --kind feature_view
```

Validation and planning are server-aware, read-only operations. Their JSON output classifies
each object as `created`, `unchanged`, or `rejected`, includes stable issue codes and JSON-style
field paths, and shows recursive `added`, `removed`, and `changed` differences for immutable
conflicts. Both commands exit nonzero when any object is rejected, making them suitable for CI.
The legacy top-level `feature-store apply` and `feature-store list` commands remain available.

The Python SDK exposes the same workflow through `validate_file`, `plan_file`, and `apply_file`
(as well as methods accepting a typed `RegistryManifest`). The corresponding HTTP endpoints
are `POST /v1/registry/validate`, `POST /v1/registry/plan`, and
`POST /v1/registry/apply`. Validation failures return a structured HTTP 200 report; malformed
request bodies still return HTTP 422. Apply reruns the preflight and commits all accepted
objects atomically.

## Registry lifecycle metadata

Manage discovery and deprecation metadata separately from immutable registry definitions:

```bash
uv run feature-store registry describe feature_view account_transaction_features \
  --version 1.0.0 --feature txn_count_1h
uv run feature-store registry metadata feature_view account_transaction_features \
  --version 1.0.0 --owner fraud-platform --tag tier=critical \
  --documentation https://docs.example.com/features/transactions
uv run feature-store registry deprecate feature_view account_transaction_features \
  --version 1.0.0 --message "migrate to 2.0.0" \
  --replacement account_transaction_features --replacement-version 2.0.0
uv run feature-store registry activate feature_view account_transaction_features \
  --version 1.0.0
```

Owners, tags, and documentation links are last-write-wins fields and can be reset with
`--clear-owners`, `--clear-tags`, and `--clear-documentation`. Creation time and the original
manifest fingerprint are derived provenance and cannot be edited. Deprecation is advisory:
planning, apply, and serving responses include stable structured warnings, but deprecated
objects and features remain readable. Historical jobs snapshot warnings at submission so job
and result metadata stay reproducible if lifecycle state later changes.

Historical requests containing at most `FS_INLINE_QUERY_LIMIT` observations return rows inline.
Larger requests return a `historical_query` job after their feature selectors and entity keys
have been validated. Poll the job and download its Parquet result when it succeeds:

```bash
uv run feature-store historical-read observations.json \
  -f account_transaction_features@1.0.0:txn_count_1h
uv run feature-store job JOB_ID
uv run feature-store job-result JOB_ID training-data.parquet
```

The download is streamed through the API; raw MinIO locations are not exposed. Query inputs and
results are retained for `FS_HISTORICAL_RESULT_TTL_SECONDS` (24 hours by default). The worker
deletes expired artifact prefixes every `FS_ARTIFACT_CLEANUP_INTERVAL_SECONDS`; durable job and
result metadata remain available after cleanup. Failed or exhausted jobs may be retried only
before their artifacts expire.

## Job operations

`GET /v1/jobs` returns `{items, next_cursor}` in newest-first `(created_at, id)` order. Its
default page size is 50 and maximum is 200. Repeat `status` or `kind` query parameters to match
any supplied value; `feature_view` is an exact pinned-view match. `created_after` is inclusive,
`created_before` is exclusive, and both require timezone-aware values. Pass `next_cursor` back as
`cursor` with the same filters to continue a stable traversal.

Every job snapshots its associated pinned views and reports structured progress: phase,
completed and total units, percentage, current partition, and update time. Backfill units are
the real daily chunks and survive automatic or manual retries through checkpoints. Other job
kinds have one unit and do not create artificial partition records. Attempt history is available
at `/v1/jobs/{id}/attempts`; daily backfill-run history is at `/v1/jobs/{id}/partitions`.

Automatic retries consume the attempt budget inside one `execution_number`. A manual retry starts
a new execution number and resets that cycle's attempt budget while retaining attempt, partition,
checkpoint, and latest cancellation metadata. Cancellation accepts either an empty body or
`{"reason": "..."}`. A running attempt is closed as cancelled; queued cancellation records only
job-level metadata.

```bash
uv run feature-store jobs --status retrying --status running --kind backfill --limit 50
uv run feature-store job-attempts JOB_ID
uv run feature-store job-partitions JOB_ID
uv run feature-store job-cancel JOB_ID --reason "superseded by corrected input"
```

Job responses always link to their own attempt and partition resources and add a result link when
downloadable. Operators may configure `FS_JOB_LOGS_URL_TEMPLATE` and
`FS_JOB_METRICS_URL_TEMPLATE` with HTTP(S) URLs containing `{job_id}`, `{kind}`, `{status}`,
`{feature_view}`, or `{schedule_id}`. Placeholder values are URL-escaped; unconfigured links are
omitted. These links do not add per-job Prometheus labels.

## Feature discovery UI

The API serves a read-only discovery workspace at [http://localhost:8000/ui](http://localhost:8000/ui).
It provides searchable entities, batch and stream sources, every pinned feature-view version,
feature services, derived dependency lineage, per-view materialization freshness, and recent job
progress. Selecting a catalog object opens its ownership, tags, lifecycle, provenance, and
immutable specification without exposing mutation controls.

The UI loads one typed `GET /v1/discovery` snapshot from the same process, so it needs no separate
frontend service or build tool. Registry writes, lifecycle changes, backfills, retries, and
cancellation remain API-, SDK-, and CLI-only until authentication and audit behavior are defined.

## Point-in-time semantics

For every observation and feature view, retrieval selects the row with the greatest feature
event timestamp less than or equal to the observation timestamp. Equal timestamps are ordered
by stable event ID. A row older than the view TTL is reported as `expired`; no prior row is
reported as `missing`. Feature values in either case are null.

All timestamps at system boundaries must include a timezone and are normalized to UTC. Backfill
ranges are start-inclusive and end-exclusive.

## Scheduled jobs and incremental materialization

The worker evaluates persisted five-field UTC cron schedules and enqueues ordinary durable jobs:

```bash
uv run feature-store schedule create hourly_backfill --kind backfill \
  --cron "0 * * * *" --feature-view account_transaction_features@1.0.0 \
  --window-seconds 3600
uv run feature-store schedule create refresh_online --kind materialization \
  --cron "*/5 * * * *" --feature-view account_transaction_features@1.0.0 \
  --lookback-seconds 3600
uv run feature-store schedule list
uv run feature-store schedule pause refresh_online
uv run feature-store schedule resume refresh_online
```

Creation, updates, and resumes choose the first occurrence strictly after the operation. After
downtime, only the latest due occurrence is generated. A schedule with a pending, retrying, or
running generated job skips all currently due occurrences. Materialization schedules also retain
feature-view-level coalescing with manual jobs and other schedules. Pausing or deleting a schedule
does not cancel existing jobs; deletion is soft so provenance remains and names cannot be reused.

Scheduled backfills cover `[scheduled_for - window_seconds, scheduled_for)`. Scheduled
materializations use `scheduled_for` as their incremental cutoff. Generated jobs expose
`schedule_id` and `scheduled_for` and use the same cancellation, retry, lease-recovery, visibility,
and execution paths as manual jobs.

An incremental materialization can also be submitted directly without calculating a start range:

```bash
uv run feature-store materialize-incremental account_transaction_features@1.0.0
```

The first successful run scans all offline history before its fixed submission-time cutoff.
Later runs scan from the last successful watermark minus the configured lookback through the
new cutoff. `FS_MATERIALIZATION_LOOKBACK_SECONDS` defaults to `3600`; use
`--lookback-seconds` for a per-run override and `--end` for a fixed UTC cutoff. Overlapping
submissions for the same pinned version coalesce onto one active job. Explicit range
materialization remains available through `feature-store materialize FEATURE_VIEW START END`.

## Freshness and serving metrics

Prometheus measures online reads/upserts, historical inline/async queries, jobs, schedules,
materialization freshness, data quality violations, and stream processing. Served-age histograms use the
persisted feature event time:
online age is measured against wall-clock read time, while historical age is measured between
the observation and selected point-in-time row. Materialization exports both watermark age and
freshest-source-event age. Queue and ledger gauges include depth and oldest-record age.

Labels are intentionally bounded: exact pinned `feature_view` references, job kind/status,
operation, and fixed outcomes/reasons. Entity/event/job IDs, source paths, offsets, and exception
text are never metric labels. Useful local queries include:

```promql
sum(rate(feature_store_online_entity_results_total{result="missing"}[5m]))
  / sum(rate(feature_store_online_entity_results_total[5m]))
histogram_quantile(0.95,
  sum by (le, feature_view) (rate(feature_store_online_served_value_age_seconds_bucket[5m])))
max by (status) (feature_store_job_queue_oldest_age_seconds)
```

The alert rules in `monitoring/prometheus/alerts.yml` are local examples only. Their thresholds
must be tuned to production traffic, feature SLAs, and retry behavior. Alertmanager is not
configured and these rules send no notifications.

## Development

```bash
uv run ruff check .
uv run mypy src
uv run pytest
uv run feature-store-benchmark --list-scenarios
```

The Docker integration test profile requires a Docker daemon. Core correctness tests use local
SQLite and Delta tables and do not require infrastructure.

## Representative load testing

The built-in benchmark suite targets the checked-in fraud example. Prepare it before running:

```bash
uv run feature-store demo
# Wait until the backfill job reports "succeeded", then populate Redis for all four accounts:
uv run feature-store materialize-incremental account_transaction_features@1.0.0 \
  --end 2025-01-04T00:00:00Z
# Wait until the materialization job reports "succeeded", then run the suite:
uv run feature-store-benchmark
```

Keep `FS_INLINE_QUERY_LIMIT` at least `1000`. The suite expects the seeded 72-hour fraud
dataset, its four accounts, the four pinned `account_transaction_features@1.0.0` features, a
completed backfill, and materialized online values. Readiness and argument failures stop the run
immediately.

Six scenarios exercise distinct payload and concurrency shapes:

| Scenario | Request shape | Features | Concurrency |
| --- | ---: | ---: | ---: |
| `online-small` | 1 entity | 1 | 1 |
| `online-batch` | 4 entities | 4 | 1 |
| `online-concurrent` | 4 entities | 4 | 8 |
| `historical-small` | 100 observations | 1 | 1 |
| `historical-wide` | 1,000 observations | 4 | 1 |
| `historical-concurrent` | 250 observations | 4 | 4 |

### Benchmark snapshot

This snapshot was recorded on 2026-08-02 using a MacBook Air 9,1 with a 1.1 GHz quad-core
Intel Core i5 and 16 GB RAM, running macOS 15.7.7 and Docker Compose v5.3.1. One default suite
used three client-cold samples and a 10-second warm phase per scenario. All measured requests
succeeded.

| Scenario | Cold p50 (ms) | Warm succeeded/attempted | Warm requests/s | Warm entities or rows/s | Warm p50 (ms) | Warm p95 (ms) | Warm p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `online-small` | 63.745 | 143/143 | 14.279 | 14.279 | 54.923 | 152.475 | 228.528 |
| `online-batch` | 75.261 | 89/89 | 8.837 | 35.347 | 86.912 | 293.181 | 334.580 |
| `online-concurrent` | 91.827 | 52/52 | 4.818 | 19.270 | 1,575.589 | 2,317.115 | 2,485.617 |
| `historical-small` | 809.548 | 12/12 | 1.108 | 110.764 | 812.389 | 1,988.768 | 1,988.768 |
| `historical-wide` | 1,126.398 | 14/14 | 1.354 | 1,353.956 | 693.827 | 1,320.508 | 1,320.508 |
| `historical-concurrent` | 260.472 | 33/33 | 3.049 | 762.345 | 1,224.183 | 1,705.353 | 1,720.126 |

Each scenario takes three client-cold samples, then runs warm for 10 seconds by default. Cold
means a new HTTP client and connection for every request. It does **not** flush Redis, restart a
service, clear a server-side cache, or change stored data. Every warm worker owns one persistent
async client, primes it once outside the measurements, and sends requests until the shared
deadline.

Use repeatable `--scenario` options to run a subset. `--iterations` remains available as an
optional cap on measured warm requests per scenario; it is useful for bounded tests and does
not replace the duration deadline. Other controls are `--duration-seconds`,
`--cold-iterations`, `--list-scenarios`, and `--output`:

```bash
uv run feature-store-benchmark --list-scenarios
uv run feature-store-benchmark --scenario online-concurrent \
  --scenario historical-concurrent --duration-seconds 20 --output benchmark.json
uv run feature-store-benchmark --iterations 200
```

Versioned JSON is always printed to stdout and is also written to `--output` when supplied. It
contains run and platform metadata, dataset assumptions, each scenario's explicit shape, and
separate cold/warm measurements. Measurements report attempted, succeeded, and failed request
counts; bounded error categories; error rate; elapsed time; successful requests per second;
successful entities or rows per second; and nearest-rank p50, p95, and p99 latency. HTTP 200 is
the only success. In particular, a historical HTTP 202 is an unexpected response because the
suite measures inline retrieval.

Individual request failures are recorded without aborting the report. The command exits nonzero
after writing the report only when a selected warm scenario has no successful requests; it does
not enforce latency, throughput, or error-rate thresholds. Results are informational and vary
with the machine, container resources, and competing load.

## Deliberate boundaries

This portfolio MVP is single-tenant and has no authentication or web dashboard. DuckDB is the
only batch engine. Batch transformations are SQL queries over a provided `source` relation;
streaming producers send already-computed feature rows. The storage interfaces are intentionally
small so Spark and cloud object-store adapters can be added later.
