# Concurrency and worker isolation

## One consumer per worker

`KafkaConsumer` is not thread-safe. The tool enforces strict isolation:

| Resource | Scope |
|----------|-------|
| `KafkaConsumer<byte[], byte[]>` | One per worker thread |
| Client ID | `{client-id-prefix}-{workerId}` |
| Poll loop | Worker thread only |
| `ProcessedOffsetTracker` | Worker thread only |
| `DelayGenerator` / `ProcessingSimulator` | Worker thread only |
| `TrackingRebalanceListener` | Registered on that worker's consumer |

Workers share only **read-only** run coordination state (stop signals, global record reservations, idle-timeout clock) and the **thread-safe** statistics sink queues.

## Worker pool

`kafka-consumer-test.workers.count` sets the fixed thread pool size. Each worker:

1. Builds its own consumer properties (including unique `client.id`).
2. Subscribes or assigns per `subscription.mode`.
3. Runs an independent poll loop until the global run controller signals shutdown.

All workers in a run use the **same consumer group** (except `ASSIGN` mode) and receive a partition subset via the configured assignor.

## Cooperative rebalance testing

Set `subscription.assignment-strategy: COOPERATIVE_STICKY` and `workers.count` ≥ 2 to exercise incremental cooperative rebalances. See `config/runs/local-cooperative.yaml`.

## Shutdown and wakeup

Shutdown is coordinated by `ShutdownCoordinator`:

1. The run controller sets a shutdown flag (stop condition met, error, or statistics queue overflow).
2. Each worker's consumer receives `wakeup()`.
3. The poll loop catches `WakeupException` **only** when shutdown was requested; otherwise the exception propagates.
4. Workers drain according to `stop.drain-current-batch`, perform optional final sync commit, close the consumer, and exit.

`WakeupException` during normal operation is not swallowed.

## Statistics writers

Four dedicated daemon writer threads drain bounded queues:

- `records.csv`
- `polls.csv`
- `commits.csv`
- `rebalances.csv`

If a queue fills and `statistics.shutdown-on-overflow` is true (default), the tool marks the run **INCOMPLETE**, increments drop counters, and requests worker shutdown.

## Poll-interval safety

Validation estimates worst-case batch processing time:

```text
max.poll.records × max(per-record delay)
```

When this exceeds `consumer.max-poll-interval`, behavior depends on `validation.poll-interval-risk-action`:

| Action | Result |
|--------|--------|
| `IGNORE` | No message |
| `WARN` | Warning with remediation hint |
| `ERROR` | Validation failure |

Reduce `max-poll-records`, delay, or increase `max-poll-interval` to stay within bounds.

## Debugging concurrent runs

Enable remote debug on all launch paths:

```bash
KCT_DEBUG=true ./bin/kafka-consumer-test.sh config/runs/local-cooperative.yaml
```

Attach your IDE to port **5005**. Each worker thread appears separately in thread dumps; consumer client IDs identify workers in broker logs.
