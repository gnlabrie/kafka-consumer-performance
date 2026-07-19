# Offsets and commits

## Processed offset tracking

Each worker maintains a `ProcessedOffsetTracker` mapping `TopicPartition → next offset to commit`.

After successful processing of a record at offset `N`, the tracker records **`N + 1`** (Kafka's commit semantics). Failed records are not advanced.

Commits never include offsets for unprocessed records.

## Initial position (per run)

| `offsets.initial-position` | Behavior |
|----------------------------|----------|
| `COMMITTED` (default) | Follow consumer-group committed offsets; `auto.offset.reset` applies only when none exist |
| `EARLIEST` | `seekToBeginning` once per partition at first assignment in the run |
| `LATEST` | `seekToEnd` once per partition at first assignment in the run |

Use `EARLIEST` for repeatable runs that share a group id and still commit during the run. Mid-run rebalances do not re-seek partitions already positioned in the same run.

## Commit modes

| Mode | Behavior |
|------|----------|
| `AUTO` | Kafka `enable.auto.commit=true` |
| `NONE` | No explicit commits (manual/auto disabled) |
| `SYNC_RECORD` | Sync commit after each successfully processed record |
| `ASYNC_RECORD` | Async commit after each successfully processed record |
| `SYNC_BATCH` | Sync commit once per poll batch after all records processed |
| `ASYNC_BATCH` | Async commit once per poll batch |
| `SYNC_INTERVAL` | Sync commit on a time interval |
| `ASYNC_INTERVAL` | Async commit on a time interval |

Explicit modes (`SYNC_*`, `ASYNC_*`) require `consumer.enable-auto-commit: false`. Validation fails if auto-commit is enabled with an explicit mode.

Interval modes require `commit.interval`.

## Async commit safety

Async callbacks record success/failure in `commits.csv`. Stale async callbacks cannot overwrite newer partition state — generation tracking rejects outdated completions.

## Rebalance handling

`TrackingRebalanceListener` records:

- `ASSIGNED`, `REVOKED`, and `LOST` events
- Timestamps and duration
- Assigned partition lists per worker

When `commit.commit-on-revoke: true` (default), workers perform a **sync commit** of processed offsets before partitions are revoked. Outcome is captured in `rebalances.csv` (`commit_on_revoke_success`).

## Final commit

When `commit.final-sync-commit: true` (default), each worker performs a final synchronous commit during shutdown after the poll loop exits.

## Stop modes and offsets

| Stop mode | Offset behavior |
|-----------|-----------------|
| `DURATION` | Stop after elapsed time; optional batch drain |
| `RECORD_COUNT` | Global reservation stops after N successful records |
| `IDLE_TIMEOUT` | Stop when no record arrives within timeout (cross-worker latest activity) |
| `END_OFFSET` | Snapshot end offsets at initial assignment; stop when all assigned partitions reach those offsets (does not extend for later production) |
| `CONTINUOUS` | Run until external shutdown |

## Example configurations

Start each run from the earliest offset (ignore prior group commits for newly assigned partitions):

```yaml
kafka-consumer-test:
  offsets:
    initial-position: EARLIEST
```

Each partition is sought once at first assignment in the run. Mid-run rebalances continue from committed offsets. See `config/scenarios/seek-earliest.yaml`.

Batch sync commit (typical test default):

```yaml
kafka-consumer-test:
  consumer:
    enable-auto-commit: false
  commit:
    mode: SYNC_BATCH
    commit-on-revoke: true
    final-sync-commit: true
```

Interval async commit:

```yaml
kafka-consumer-test:
  commit:
    mode: ASYNC_INTERVAL
    interval: 5s
```

End-offset drain:

```yaml
kafka-consumer-test:
  stop:
    mode: END_OFFSET
    drain-current-batch: true
  consumer:
    auto-offset-reset: EARLIEST
```

See `config/runs/local-end-offset.yaml`.

## CSV output

Commit events are written to `commits.csv` with columns documented in [output-formats.md](output-formats.md).
