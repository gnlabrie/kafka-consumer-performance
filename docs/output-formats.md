# Output formats

Statistics and summaries are written under `kafka-consumer-test.statistics.output-directory` (default `output`). Each run should use a dedicated subdirectory (see `config/runs/*.yaml`).

## CSV files

| File | Description |
|------|-------------|
| `records.csv` | Per-record processing detail |
| `polls.csv` | Per-poll timing |
| `commits.csv` | Offset commit outcomes |
| `rebalances.csv` | Consumer group rebalance events |
| `summary.json` | Aggregate run summary (when enabled) |

### `records.csv`

| Column | Description |
|--------|-------------|
| `timestamp_utc` | Row write time (processing completed) |
| `worker_id` | Worker identifier |
| `client_id` | Kafka client id |
| `group_id` | Consumer group id |
| `topic` | Topic name |
| `partition` | Partition number |
| `offset` | Record offset |
| `kafka_timestamp_utc` | Broker timestamp |
| `poll_started_utc` | Poll start for this batch |
| `poll_completed_utc` | Poll end for this batch |
| `processing_started_utc` | Processing start |
| `processing_completed_utc` | Processing end |
| `configured_delay_ms` | Requested processing delay |
| `actual_delay_ms` | Measured processing delay |
| `key_bytes` | Serialized key size |
| `value_bytes` | Serialized value size |
| `success` | Processing succeeded |
| `error` | Sanitized error message (if any) |
| `producer_created_at_epoch_ms` | Optional `kpt-created-at-epoch-ms` header |
| `producer_sequence` | Optional `kpt-sequence-number` header |
| `producer_run_id` | Optional `kpt-run-id` header |
| `e2e_latency_ms` | End-to-end latency when producer timestamp present |

### `polls.csv`

| Column | Description |
|--------|-------------|
| `timestamp_utc` | Poll completion time |
| `worker_id` | Worker identifier |
| `client_id` | Kafka client id |
| `poll_started_utc` | Poll start |
| `poll_completed_utc` | Poll end |
| `duration_ms` | Poll duration |
| `record_count` | Records returned |
| `empty` | True when poll returned zero records |

### `commits.csv`

| Column | Description |
|--------|-------------|
| `timestamp_utc` | Commit completion time |
| `worker_id` | Worker identifier |
| `client_id` | Kafka client id |
| `async` | Async commit flag |
| `success` | Commit succeeded |
| `partition_count` | Partitions in commit |
| `duration_ms` | Commit duration |
| `error` | Sanitized error (if any) |
| `generation` | Async generation guard |

### `rebalances.csv`

| Column | Description |
|--------|-------------|
| `timestamp_utc` | Event time |
| `worker_id` | Worker identifier |
| `client_id` | Kafka client id |
| `event_type` | `ASSIGNED`, `REVOKED`, or `LOST` |
| `partitions` | Affected partitions |
| `started_utc` | Callback start |
| `completed_utc` | Callback end |
| `duration_ms` | Callback duration |
| `commit_on_revoke_success` | Revoke commit outcome (if applicable) |
| `error` | Sanitized error (if any) |

## Console summary

Printed when `summary.console-enabled: true`. Includes:

- Run status (`COMPLETED`, `INCOMPLETE`, `FAILED`)
- Start/completion timestamps and duration
- Throughput (`recordsPerSecond`, `bytesPerSecond`)
- Global and per-worker/topic/partition counters (`received`, `processed`, `failed`, `bytes`)
- Poll, commit, and rebalance totals
- Processing latency percentiles (p50, p95, p99, max)
- Dropped statistics counts (if any)
- Reconciliation issues (if counters mismatch)
- Output file paths

## JSON summary (`summary.json`)

Written when `summary.json-enabled: true` to `{output-directory}/{json-filename}`.

Top-level fields (Jackson-serialized `RunSummary`):

| Field | Type | Description |
|-------|------|-------------|
| `status` | enum | `COMPLETED`, `INCOMPLETE`, `FAILED` |
| `startedAt` | instant | Run start (UTC) |
| `completedAt` | instant | Run end (UTC) |
| `duration` | ISO-8601 duration | Elapsed time |
| `configSnapshot` | string | Sanitized effective configuration |
| `outputFiles` | map | Logical name → absolute path |
| `global` | object | `{received, processed, failed, bytes}` |
| `workers` | map | Worker id → counter snapshot |
| `topics` | map | Topic → counter snapshot |
| `partitions` | map | `{topic, partition}` → counter snapshot |
| `processingLatency` | object | HdrHistogram snapshot (p50/p95/p99/max, count) |
| `pollCount` | long | Total polls |
| `emptyPollCount` | long | Empty polls |
| `commitCount` | long | Commit attempts |
| `successfulCommitCount` | long | Successful commits |
| `failedCommitCount` | long | Failed commits |
| `rebalanceCounts` | map | Event type → count |
| `workerAssignments` | map | Worker id → assigned partition list |
| `droppedStatistics` | object | Per-queue drop counts |
| `reconciliationIssues` | list | Counter mismatches |
| `recordsPerSecond` | double | Average throughput |
| `bytesPerSecond` | double | Average byte throughput |

## Incomplete runs

When statistics queues overflow (and `shutdown-on-overflow` is true), the run status is **`INCOMPLETE`**. Drop counts appear in the summary; investigate queue capacity or reduce per-record CSV volume.

## Git ignore

Generated artifacts are ignored by default: `output/`, `results/`, `*.csv`, `summary.json`. See root `.gitignore`.
