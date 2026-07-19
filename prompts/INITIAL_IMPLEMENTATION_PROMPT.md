# Initial implementation — Kafka Consumer Test Tool

Implement the Kafka Consumer Test Tool described by `AGENTS.md` and `.cursor/rules/*.mdc`.

Work incrementally. Do not implement producer or Kafka Streams features.

## Build

Create a Java 21 Maven Spring Boot 3.5.x non-web application using native `KafkaConsumer<byte[], byte[]>`.

Add Spring Kafka dependency management, Configuration Processor, Jackson YAML, Commons CSV, HdrHistogram, Micrometer, JUnit 5, AssertJ, Mockito, Awaitility, Testcontainers Kafka, ArchUnit, Maven Enforcer, Checkstyle, SpotBugs, JaCoCo, and Maven Wrapper.

## Configuration

Use `kafka-consumer-test` as the root prefix.

Create typed configuration for:

- execution mode;
- run metadata;
- connection, topics, pattern, group, and client prefix;
- worker count;
- security;
- subscription and assignment strategy;
- consumer properties;
- processing delay;
- commit mode;
- stop condition;
- statistics;
- summary.

Support `RUN`, `VALIDATE`, and `SHOW_EFFECTIVE_CONFIG`.

Validate all cross-field rules before connections or output creation. Include a max-poll risk calculation based on maximum records and maximum processing delay.

## Security

Implement PLAINTEXT, SSL, MTLS, SASL_PLAINTEXT_GSSAPI, and SASL_SSL_GSSAPI. Support truststore, keystore, endpoint identification, keytab, principal, ticket cache, service name, and optional advanced JAAS configuration.

Never expose secrets.

## Processing delays

Implement no delay, fixed delay, uniform variable delay, normal variable delay, and exponential variable delay.

Clamp values, support deterministic seeds, and use interruptible sleeping.

Support per-record and per-batch processing.

## Workers

Create a coordinator, worker factory, consumer worker, run controller, lifecycle model, and shutdown coordinator.

Each worker owns one KafkaConsumer. Use unique client IDs and a fixed-size executor. Use `wakeup()` for shutdown.

## Subscription and rebalances

Support topic subscription, regex subscription, and explicit assignment.

Implement rebalance tracking for assigned, revoked, and lost partitions, commit-on-revoke outcomes, and duration.

Support range, round-robin, sticky, and cooperative-sticky assignment strategies.

## Stop modes

Implement duration, global record count, global idle timeout, end-offset snapshot, and continuous operation.

Support draining the current batch.

## Offset commits

Implement AUTO, NONE, SYNC_RECORD, ASYNC_RECORD, SYNC_BATCH, ASYNC_BATCH, SYNC_INTERVAL, and ASYNC_INTERVAL.

Commit only processed offsets. Support final synchronous commit and commit on revoke. Record commit timing and errors.

## Statistics

Create immutable record, poll, commit, rebalance, and worker statistics.

Use bounded queues and dedicated CSV writers. Produce separate CSV files for records, polls, commits, and rebalances.

Capture worker/client/group, topic/partition/offset, Kafka timestamp, poll and processing timestamps, configured and actual delays, sizes, commit details, success, and sanitized errors.

Read producer timestamp headers when present and calculate end-to-end latency.

## Summary

Produce console and JSON summaries with sanitized configuration, worker assignments, rebalances, records received/processed/failed, bytes, throughput, poll statistics, processing percentiles, commit statistics, grouped errors, per-worker/topic/partition results, dropped rows, output filenames, and final status.

Reconcile all totals.

## Scripts and editor support

Create:

- `bin/kafka-consumer-test.sh`
- `bin/validate-config.sh`
- `bin/show-effective-config.sh`
- `.vscode/extensions.json`
- `.vscode/settings.json`
- `.vscode/tasks.json`
- `.vscode/launch.json`

## Examples

Create profile, security, scenario, and run configuration examples for PLAINTEXT, mTLS, GSSAPI keytab, no delay, fixed delay, variable delay, end-offset, idle timeout, and cooperative rebalance tests.

Use fictional values and environment variables.

## Tests and documentation

Add unit, concurrency, integration, and architecture tests. Use partitioned Testcontainers topics to validate worker assignment.

Create README and documentation for architecture, configuration, concurrency, processing simulation, offsets, authentication, outputs, Cursor/VS Code development, examples, and tests.

Before completion, run `./mvnw clean verify`, correct all failures, show the tree, explain primary classes, provide complete examples and CSV headers, show a sample summary, and list deferred functionality.
