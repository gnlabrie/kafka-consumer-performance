# Kafka Consumer Test Tool

A Java 21 Spring Boot command-line tool for **controlled Kafka consumer testing**: multi-worker consumption, processing delay simulation, configurable commit strategies, rebalance tracking, and detailed CSV plus summary output.

YAML is the primary configuration interface. External run files combine security snippets, scenarios, and stop conditions without code changes.

## Features

- PLAINTEXT, SSL, mTLS, and SASL/GSSAPI (Kerberos) security modes
- Multiple worker threads — exactly one `KafkaConsumer` per worker
- Processing simulation: fixed or variable delays (uniform, normal, exponential)
- Commit modes: auto, none, per-record/batch sync/async, interval sync/async
- Stop modes: duration, record count, idle timeout, end offset, continuous
- Record, poll, commit, and rebalance CSV statistics with JSON/console summaries
- Configuration validation and sanitized effective-config display

## Requirements

- JDK 21
- Apache Maven (wrapper included: `mvnw` / `mvnw.cmd`)
- Docker (optional, for Testcontainers integration tests)

## Build

```bash
./mvnw clean verify
```

Package executable JAR:

```bash
./mvnw package
```

Artifact: `target/kafka-consumer-test-tool-0.1.0-SNAPSHOT.jar`

## Quick start

Validate example configuration (no Kafka connection):

```bash
bin/validate-config.sh config/runs/local-plaintext.yaml
```

Run a test (requires reachable brokers and topic):

```bash
bin/kafka-consumer-test.sh config/runs/local-plaintext.yaml
```

**Windows:** use `bin\kafka-consumer-test.cmd`, `bin\validate-config.cmd`, and `bin\show-effective-config.cmd`.

Optional remote debug (`KCT_DEBUG=true` → port 5005):

```bash
KCT_DEBUG=true bin/kafka-consumer-test.sh config/runs/local-plaintext.yaml
```

Launchers prefer `target/*.jar` when present; otherwise they fall back to `./mvnw spring-boot:run`.

## Configuration layout

| Path | Purpose |
|------|---------|
| `src/main/resources/application.yaml` | Packaged defaults |
| `src/main/resources/application-local.yaml` | `local` profile (PLAINTEXT localhost) |
| `src/main/resources/application-secure.yaml` | `secure` profile (TLS/Kerberos placeholders) |
| `config/security/` | Security snippets |
| `config/scenarios/` | Processing, stop, rebalance snippets |
| `config/runs/` | Full runnable scenarios |
| `config/profiles/local.yaml` | Profile documentation |

All properties use the prefix **`kafka-consumer-test`** with kebab-case keys. Secrets via `${ENV_VAR}` — see fictional examples in `config/security/`.

Example brokers and topics in sample configs: `broker.example.test:9092`, topic `consumer-test-events`, group `kct-demo-group`.

## Documentation

| Document | Topic |
|----------|-------|
| [docs/architecture.md](docs/architecture.md) | Packages, poll loop, threading |
| [docs/configuration.md](docs/configuration.md) | Full property reference |
| [docs/concurrency.md](docs/concurrency.md) | Worker isolation, wakeup shutdown |
| [docs/processing-simulation.md](docs/processing-simulation.md) | Delay modes and distributions |
| [docs/offsets-and-commits.md](docs/offsets-and-commits.md) | Offset tracking and commit modes |
| [docs/authentication.md](docs/authentication.md) | TLS, mTLS, Kerberos |
| [docs/output-formats.md](docs/output-formats.md) | CSV columns and summary JSON |
| [docs/cursor-vscode.md](docs/cursor-vscode.md) | IDE run and debug |
| [docs/examples.md](docs/examples.md) | Runnable scenario matrix |
| [docs/testing.md](docs/testing.md) | Maven verification and tests |

Agent and contributor guidelines: [AGENTS.md](AGENTS.md)

## Output

Results are written to `kafka-consumer-test.statistics.output-directory` (example runs use `results/<run-name>/`):

- `records.csv`, `polls.csv`, `commits.csv`, `rebalances.csv`
- `summary.json` (when enabled)

Generated artifacts are git-ignored (`output/`, `results/`, `*.csv`).

## License

See project license file if present.
