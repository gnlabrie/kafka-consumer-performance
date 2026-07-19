# Architecture

The Kafka Consumer Test Tool is a Java 21 Spring Boot command-line application for controlled consumer benchmarking and behavior testing. YAML configuration drives each run; the application exits when the configured stop condition is met and writes CSV detail plus console/JSON summaries.

## Package layout

| Package | Responsibility |
|---------|----------------|
| `config` | Typed `kafka-consumer-test.*` properties, validation, effective-config rendering |
| `kafka` | `KafkaConsumer` factory, native client property mapping, subscription |
| `execution` | Worker threads, poll loop, run coordination, stop modes, shutdown |
| `processing` | Delay simulation (`NONE`, `FIXED`, `VARIABLE`) and interruptible sleep |
| `offset` | Processed offset tracking, commit decisions, sync/async commit execution |
| `rebalance` | `ConsumerRebalanceListener` callbacks and revoke commit handling |
| `statistics` | Bounded queues, dedicated CSV writers, aggregate counters, HdrHistogram |
| `summary` | Run summary assembly, reconciliation, console and JSON output |
| `util` | Producer header parsing, secret masking |

## Threading model

- A fixed-size executor runs one **worker thread** per configured worker (`kafka-consumer-test.workers.count`).
- Each worker owns exactly one `KafkaConsumer<byte[], byte[]>`, one poll loop, one offset tracker, one commit coordinator, and one delay generator.
- `KafkaConsumer` is **never shared** between threads.
- Statistics are enqueued from workers; **dedicated writer threads** flush CSV files. Workers never write CSV directly.
- Shutdown uses `consumer.wakeup()`; `WakeupException` is caught only at the poll-loop boundary during requested shutdown.

## Poll loop (per worker)

For every iteration:

1. Capture poll start time (`Instant.now()`).
2. Call `consumer.poll(timeout)`.
3. Capture poll completion; record poll duration and record count.
4. Process each record (optional simulated delay after receipt, never before poll).
5. Update processed offsets in the per-worker tracker.
6. Commit according to `kafka-consumer-test.commit.mode`.
7. Evaluate global stop conditions and return to poll before `max.poll.interval.ms` is exceeded.

Processing delay is applied **after** records are received. The loop does not sleep before polling.

## Execution modes

| Mode | Behavior |
|------|----------|
| `RUN` | Validate configuration, connect, consume until stop condition |
| `VALIDATE` | Validate configuration only; no Kafka connection |
| `SHOW_EFFECTIVE_CONFIG` | Print sanitized effective configuration |

## Run lifecycle

```mermaid
flowchart TD
  A[Load YAML + profiles] --> B[Validate configuration]
  B --> C{execution-mode}
  C -->|VALIDATE| D[Exit 0/1]
  C -->|SHOW_EFFECTIVE_CONFIG| E[Print sanitized config]
  C -->|RUN| F[Start CSV writers]
  F --> G[Start worker threads]
  G --> H[Poll / process / commit]
  H --> I{Stop condition?}
  I -->|No| H
  I -->|Yes| J[Final sync commit]
  J --> K[Shutdown workers + writers]
  K --> L[Reconcile + write summary]
```

## Design constraints

- Consumption, processing simulation, offset management, statistics, and summaries are **separated** packages.
- No producer or Kafka Streams functionality.
- Secrets are masked in logs, validation output, effective configuration, CSV error columns, and summaries.
