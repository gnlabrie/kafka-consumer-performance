# Kafka Consumer Test Tool — Agent Instructions

## Purpose

Build a Java 21 Spring Boot command-line tool for controlled Kafka consumer testing.

The tool must support:

- PLAINTEXT, SSL, mTLS, SASL_PLAINTEXT/GSSAPI, and SASL_SSL/GSSAPI;
- multiple consumer worker threads;
- exactly one `KafkaConsumer<byte[], byte[]>` per worker;
- shared consumer-group subscription;
- fixed or variable processing delays;
- uniform, normal, and exponential delay distributions;
- configurable offset commit strategies;
- duration, record-count, idle-timeout, end-offset, and continuous runs;
- record, poll, commit, rebalance, worker, topic, and partition statistics;
- CSV details and console/JSON summaries.

Do not add producer or Kafka Streams functionality unless explicitly requested.

## Baseline

Use Java 21, Spring Boot 3.5.x, Maven, native KafkaConsumer, Spring Kafka dependency management, Spring Boot Configuration Processor, Jackson YAML, Apache Commons CSV, HdrHistogram, Micrometer, JUnit 5, AssertJ, Mockito, Awaitility, Testcontainers Kafka, ArchUnit, Maven Enforcer, Checkstyle, SpotBugs, and JaCoCo.

## Configuration

YAML is the primary interface.

Use:

1. packaged `application.yaml`;
2. Spring profiles for environment defaults;
3. external run YAML files for scenarios;
4. environment variables for secrets;
5. limited standard Spring Boot overrides.

Normal launch:

```bash
./bin/kafka-consumer-test.sh config/runs/local-plaintext.yaml
```

Use `kafka-consumer-test` as the root configuration prefix.

## Packages

Use:

- `config`
- `kafka`
- `execution`
- `processing`
- `offset`
- `rebalance`
- `statistics`
- `summary`
- `util`

Keep consumption, delay simulation, offset management, output, and summary generation separated.

## Consumer threading

`KafkaConsumer` is not thread-safe.

Never share a consumer between workers. Each worker owns its consumer, poll loop, client ID, delay generator, offset tracker, statistics, and lifecycle.

Use a fixed-size executor. Use `consumer.wakeup()` for shutdown. Catch `WakeupException` only at the poll-loop boundary and treat it as normal only during requested shutdown.

## Poll loop

For every poll:

1. capture poll start;
2. call `poll`;
3. capture completion;
4. record poll duration/count;
5. process records;
6. update processed offsets;
7. commit as configured;
8. return to poll before `max.poll.interval.ms`.

Do not sleep before polling. Apply processing delay only after receipt. Never commit before successful processing. Never write CSV from a worker.

## Processing simulation

Support `NONE`, `FIXED`, and `VARIABLE`.

Variable distributions:

- `UNIFORM`
- `NORMAL`
- `EXPONENTIAL`

Clamp generated values to configured bounds. Support deterministic seeds. Measure actual duration with `System.nanoTime()`. Sleep must be interruptible. Support per-record and per-batch delay; default to per-record.

## Commits

Support:

- `AUTO`
- `NONE`
- `SYNC_RECORD`
- `ASYNC_RECORD`
- `SYNC_BATCH`
- `ASYNC_BATCH`
- `SYNC_INTERVAL`
- `ASYNC_INTERVAL`

Explicit commits require `enable.auto.commit=false`.

Commit the next offset after the highest successfully processed record per partition. Never commit unprocessed records. Record sync and async outcomes. Prevent stale async state from replacing newer state. Support final sync commit and commit on revoke. Support `offsets.initial-position` (`COMMITTED`, `EARLIEST`, `LATEST`) with seek-once-per-partition at first assignment in a run.

## Rebalances

Implement `ConsumerRebalanceListener`.

Record assigned, revoked, and lost partitions; timestamps; duration; worker assignment; and commit-on-revoke outcome. Keep callbacks short and non-blocking.

## Stop modes

Support:

- `DURATION`
- `RECORD_COUNT`
- `IDLE_TIMEOUT`
- `END_OFFSET`
- `CONTINUOUS`

Coordinate record reservations globally. Idle timeout uses the latest record time across workers. End-offset mode snapshots end offsets after assignment and does not extend targets for later messages.

## Poll interval validation

Calculate:

```text
max.poll.records × maximum per-record delay
```

Compare with `max.poll.interval.ms`.

Support `IGNORE`, `WARN`, and `ERROR`. Report the calculated duration and remediation.

## Timing and statistics

Use `Instant.now()` for UTC trace timestamps and `System.nanoTime()` for elapsed durations.

Use immutable statistics records, bounded queues, and dedicated writers for record, poll, commit, and rebalance CSV files. Use Apache Commons CSV and HdrHistogram.

Never silently drop statistics. Queue overflow must increment drops, mark the run incomplete, and request shutdown by default.

Reconcile global, worker, topic, and partition totals.

Optionally read producer headers:

- `kpt-created-at`
- `kpt-created-at-epoch-ms`
- `kpt-sequence-number`
- `kpt-run-id`

## Security

Never expose passwords, keytabs, JAAS content, ticket cache information, private keys, or authentication secrets. Sanitize logs, exceptions, validation output, effective configuration, CSV, and summaries.

## Java style

Use constructor injection, immutable records/final classes, typed configuration, `Duration`, `DataSize`, `Path`, and enums.

Do not use field injection, Lombok, generic Helper/Manager/Utils classes, broad exception catches, or hidden failures.

## Testing

Add tests for configuration, delay generation/clamping, seeds, worker isolation, stop modes, offset tracking, commit decisions, async callbacks, wakeup shutdown, rebalances, poll-interval risk, masking, CSV, percentiles, and summary reconciliation.

Use Testcontainers for Kafka integration, Awaitility for asynchronous behavior, temporary directories for output, and ArchUnit for package rules.

Run:

```bash
./mvnw clean verify
```

Do not disable quality gates.

## Workflow

Inspect code and tests, make the smallest coherent change, update tests, implement, run targeted tests, run full verification, update docs, and summarize changes.

Never commit real credentials, certificates, keytabs, principals, or internal hostnames.
