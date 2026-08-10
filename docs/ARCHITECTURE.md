# Architecture

The distributed feature store is a local-first, dual-store system. Postgres provides the
control plane, Delta Lake on MinIO provides historical storage, Redis provides low-latency
online storage, and Redpanda connects the streaming path.

```text
                       ┌──────────── Control plane ────────────┐
CLI / Python SDK ────> │ FastAPI ─────> Postgres               │
                       │                 • registry definitions │
                       │                 • durable jobs         │
                       └───────┬─────────────────┬──────────────┘
                               │                 │
                    historical/online reads     job requests
                               │                 │
        ┌──────────────────────┘                 ▼
        │                                 Background worker
        │                                  • backfill
│                                  • materialize
│                                  • offline append
│                                  • historical query
        │
┌───────▼──────── Offline path ───────────────────────────────────┐
│ Batch source on MinIO                                          │
│       │                                                        │
│       ▼                                                        │
│ DuckDB SQL transformations over PyArrow                        │
│       │                                                        │
│       ▼                                                        │
│ Versioned Delta tables on MinIO ───> DuckDB point-in-time join │
└──────────────────────────┬─────────────────────────────────────┘
                           │ materialize latest row/entity
                           ▼
                    Redis online store
                           ▲
                           │ atomic latest-value upsert
┌──────────────────────────┴── Streaming path ───────────────────┐
│ Feature producer ──> Redpanda ──> Stream consumer              │
│                                      │                         │
│                                      ├── validate + ledger     │
│                                      ├── idempotent Redis      │
│                                      ├── stage batch on MinIO  │
│                                      ├── enqueue offline append│
│                                      └── invalid events → DLQ  │
└────────────────────────────────────────────────────────────────┘
```

## Service layer

Clients use the CLI, Python SDK, or HTTP API. The FastAPI service exposes registry management,
online retrieval, historical retrieval, and durable job operations. It also provides liveness
and readiness checks, Prometheus metrics, and request IDs.

The API process is intentionally thin and delegates behavior to the registry, online store,
offline store, historical retriever, and job service. The relevant implementations are
[`api.py`](../src/feature_store/api.py) and [`sdk.py`](../src/feature_store/sdk.py).

## Registry and job control plane

Postgres stores three kinds of state:

- Immutable registry records for entities, batch sources, stream sources, feature views, and
  feature services.
- Durable backfill, materialization, offline-append, and historical-query jobs, including status,
  checkpoints, progress, execution cycles, cancellation metadata, and private artifact references.
- Indexed job-to-feature-view snapshots plus durable attempt and daily backfill-partition history.
- A durable stream-event ledger keyed by feature view and event ID.
- Incremental materialization state per exact feature-view version, including the successful
  cutoff watermark, source freshness, active reservation, and last successful job.

Feature views have semantic identities such as `account_transaction_features@1.0.0`. Applying
different content under an existing identity causes a conflict, while reapplying identical
content is idempotent. Feature services provide pinned contracts composed of exact feature
references such as `account_transaction_features@1.0.0:txn_count_1h`.

The API also serves a dependency-free read-only discovery UI at `/ui`. Its typed `/v1/discovery`
snapshot combines registry descriptors with lineage derived from immutable references,
materialization freshness state, and a bounded recent-job page. Static HTML, CSS, and JavaScript
ship inside the Python package and call only same-origin read endpoints. The UI has no mutation
routes, credentials, or browser-side persistence.

Workers poll Postgres and claim pending work, due retries, or expired leases with row locking
and an atomic ownership update. Each attempt receives a private lease token and a 30-second
lease; a separate database session renews the lease every 10 seconds while execution is
blocked. Checkpoints, completion, failure, and stream-ledger finalization are fenced by that
token, so a worker that loses ownership cannot commit stale state.

Retryable failures use bounded exponential backoff (5 seconds, then 10 seconds, capped at 60)
and stop after the job's snapshotted three-attempt budget. Deterministic registry, payload,
schema, Delta-content, Arrow-validation, and DuckDB-query failures terminate immediately.
Expired final attempts become `exhausted`; operators may manually reset either `failed` or
`exhausted` jobs. Automatic attempts share an execution number; a manual reset increments it and
resets only that cycle's attempt budget. Backfills remain checkpointed in daily chunks and each
real chunk has a lease-fenced partition-run record. See
[`registry.py`](../src/feature_store/registry.py), [`jobs.py`](../src/feature_store/jobs.py), and
[`worker.py`](../src/feature_store/worker.py).

Job API responses expose structured progress, pinned feature views, execution and attempt counts,
the next eligible attempt, worker ownership, lease expiry, cancellation metadata, and failure
classification; the lease token is private and never serialized. Cursor discovery is ordered by
`(created_at, id)` descending and uses an indexed feature-view association instead of inspecting
JSON payloads. `started_at` is the latest attempt start, while `finished_at` is reserved for
terminal states. Cancellation accepts pending, retrying, or running work, and manual retry
accepts failed or exhausted work. Claiming creates an attempt in the same transaction; completion,
failure, partition updates, cancellation, and lease-expiry recovery close history with the owning
lease token.

## Offline and batch path

Batch sources and computed feature views are Delta Lake tables stored in MinIO:

1. A backfill job reads the source range, including the feature view's TTL lookback.
2. DuckDB executes the feature view's SQL over a PyArrow `source` relation.
3. The worker validates required output columns and declared types.
4. Results are partitioned by event date and written to the versioned view path.
5. Replayed backfills replace affected partitions rather than duplicating their rows.

The offline storage adapter supports Delta reads, appends, partition replacement, and staging
cleanup. See [`offline.py`](../src/feature_store/offline.py).

## Historical retrieval

Historical queries resolve either explicit pinned features or a named feature service. DuckDB
joins observations to offline feature rows by:

- Matching entity keys.
- Requiring the feature event time to be at or before the observation time.
- Selecting the newest eligible event.
- Using event ID as the deterministic tie-breaker.
- Returning null feature values with `missing` or `expired` status when appropriate.

Timestamps must include a timezone and are normalized to UTC at system boundaries. Queries at
or below 10,000 observations run synchronously. Larger requests resolve their feature contract
and entity keys before the API stages JSON input and creates a durable job. Workers write each
attempt to a unique Parquet object and publish its metadata only while holding the job lease.
Clients download successful results through the API as a streamed Parquet response; object-store
URIs remain private.

Inputs and results have a shared 24-hour default retention period. A periodic worker sweep
deletes the whole artifact prefix after expiry and records cleanup while preserving the job and
result metadata. Failed, exhausted, and cancelled jobs retain their input for the same period,
and manual retry is rejected once the artifacts expire. See
[`pit.py`](../src/feature_store/pit.py).

## Online serving

Redis stores one hash per feature-view and entity-key combination. Each hash contains the latest
feature values together with the source event timestamp and event ID.

Updates use a Lua script so comparison and mutation are atomic. An event is ignored if Redis
already contains a newer timestamp, or an equal timestamp with a greater or equal event ID.
This provides replay safety and protects the online store from out-of-order delivery.

Online reads resolve the requested feature contract through the registry and retrieve the
latest hashes from Redis. See [`online.py`](../src/feature_store/online.py).

## Streaming path

The stream consumer subscribes to registry-defined Redpanda topics and:

1. Parses and validates each event against its pinned feature view.
2. Sends malformed or schema-invalid events to a dead-letter topic.
3. Registers the canonical payload as `pending` in Postgres before updating Redis.
4. Ignores an exact durable duplicate, or dead-letters conflicting content that reuses the same
   `(feature_view, event_id)`.
5. Atomically updates Redis and buffers one payload per durable identity while retaining all
   Kafka messages whose offsets must be committed.
6. Writes each batch to a unique staging Delta table in MinIO.
7. Creates an `offline_append` job and marks its ledger records `staged` in one Postgres
   transaction.
8. Commits Kafka offsets only after that transaction succeeds.
9. Lets the worker append only event IDs not already present in the permanent Delta table.
10. Marks the owning job successful and its ledger records `applied` in one lease-fenced
    database commit, then performs best-effort staging cleanup.

On startup the single supported consumer recovers every `pending` payload from the ledger,
replays the idempotent Redis update, and stages it even if the original process failed before
buffering. A crash after staging but before offset commit is safe because the replay observes a
durable `staged` identity. Worker retries and lease recovery are also safe after a successful
Delta write: existing canonically equivalent rows are skipped, while conflicting content
fails the job terminally. A stale worker cannot mark ledger rows `applied`. Ledger records are
retained indefinitely in this first version. See
[`ledger.py`](../src/feature_store/ledger.py), [`streaming.py`](../src/feature_store/streaming.py),
and [`jobs.py`](../src/feature_store/jobs.py).

## Observability

Each process exposes Prometheus metrics: API `:8000/metrics`, worker `:9101/metrics`, and stream
consumer `:9102/metrics`. `FS_METRICS_HOST`, `FS_WORKER_METRICS_PORT`, and
`FS_STREAM_METRICS_PORT` configure the dedicated exporters. Metric definitions are centralized
in `observability.py`; labels are limited to operator-controlled pinned feature-view references
and bounded enums such as operation, status, outcome, and dead-letter reason.

Online serving observes the wall-clock age of Redis values. Historical joins compute an
internal age from observation time to the selected feature event, observe it, and remove the
column before constructing any API or Parquet result. Database-backed gauges expose active job
queues, active/paused/overdue schedules, incremental materialization watermark/source age, and
pending/staged ledger backlog. Schedule evaluation counters use only fixed outcome labels;
schedule IDs and names are never metric labels.
The stream consumer categorizes dead letters as `validation`, `identity_conflict`, or
`processing_failure`; exception text remains only in logs and DLQ headers.

Compose provisions Prometheus scrape targets, local example alert rules, and a Grafana dashboard
for serving, freshness, jobs, lag, dead letters, and staging. The thresholds are demonstrations,
not production SLOs, and no Alertmanager is included.

## Materialization

A materialization job bridges the offline and online stores. Explicit jobs read their requested
range. Incremental jobs reserve one active job per pinned feature-view version and use a fixed
cutoff: the first run scans all history, while later runs push a
`[watermark - lookback, cutoff)` predicate into the Delta read. The worker selects the latest
row for each entity using event time and event ID ordering and upserts through the same
replay-safe online-store interface used by streaming. Successful writes and rejected older or
equal values are reported separately.

Only the lease-fenced success transaction advances the watermark and publishes source
freshness. Automatic retries retain the reservation; cancellation or terminal exhaustion
releases it, and manual retry must reacquire it.

The worker evaluates persisted UTC schedules. It locks due rows, coalesces missed occurrences to
the latest due minute, atomically creates a normal job and advances the next occurrence, and skips
due work while that schedule has an active generated job. Incremental schedules additionally use
the feature-view reservation, so manual or differently scheduled work can satisfy the concurrency
guard without acquiring schedule provenance. Failed enqueue transactions leave the schedule due
for a later polling cycle.

## Local deployment

Docker Compose runs:

- The FastAPI service.
- One background worker.
- One streaming consumer.
- Postgres.
- Redis.
- MinIO and its bucket initializer.
- Redpanda.
- Prometheus and Grafana.

The project therefore demonstrates distributed-system boundaries, durable handoffs, consistent
batch and streaming representations, and separate online and offline retrieval paths. The
current deployment remains an intentionally single-tenant, single-machine MVP rather than a
horizontally scaled production cluster. See [`compose.yaml`](../compose.yaml).
