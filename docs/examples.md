# Examples

Runnable scenarios live under `config/runs/`. Snippets under `config/security/` and `config/scenarios/` are imported with `spring.config.import`.

## Quick start (validate only)

No Kafka cluster required:

```bash
bin/validate-config.sh config/runs/local-plaintext.yaml
```

Windows:

```cmd
bin\validate-config.cmd config\runs\local-plaintext.yaml
```

Show effective configuration:

```bash
bin/show-effective-config.sh config/runs/local-plaintext.yaml
```

## Run against a cluster

1. Edit bootstrap servers and credentials in the run YAML or environment.
2. Ensure the topic `consumer-test-events` exists (or change `topics.topics`).
3. Run:

```bash
./bin/kafka-consumer-test.sh config/runs/local-plaintext.yaml
```

Packaged JAR (after `./mvnw package`):

```bash
java -jar target/kafka-consumer-test-tool-0.1.0-SNAPSHOT.jar \
  --spring.config.additional-location=file:config/runs/local-plaintext.yaml
```

## Example matrix

| Run file | Security | Processing | Stop condition |
|----------|----------|------------|----------------|
| `local-plaintext.yaml` | PLAINTEXT | None | 2 min duration |
| `local-mtls.yaml` | mTLS | None | 2 min duration |
| `local-gssapi.yaml` | SASL_SSL + GSSAPI keytab | None | 2 min duration |
| `local-fixed-delay.yaml` | PLAINTEXT | Fixed 25 ms | 2 min duration |
| `local-variable-delay.yaml` | PLAINTEXT | Uniform 5–50 ms | 2 min duration |
| `local-end-offset.yaml` | PLAINTEXT | None | End offset |
| `local-idle-timeout.yaml` | PLAINTEXT | None | 30 s idle |
| `local-cooperative.yaml` | PLAINTEXT | None | 5 min; 2 workers, cooperative sticky |

## Composing a custom run

```yaml
spring:
  profiles:
    active: local
  config:
    import:
      - optional:file:../security/plaintext.yaml
      - optional:file:../scenarios/fixed-delay.yaml

kafka-consumer-test:
  run:
    name: my-custom-run
  connection:
    bootstrap-servers:
      - broker.example.test:9092
  group:
    group-id: kct-demo-group
  topics:
    topics:
      - consumer-test-events
  stop:
    mode: RECORD_COUNT
    record-count: 10000
  statistics:
    output-directory: results/my-custom-run
```

## Profiles

| Profile file | Activation | Purpose |
|--------------|------------|---------|
| `application-local.yaml` | `spring.profiles.active=local` | localhost PLAINTEXT defaults |
| `application-secure.yaml` | `spring.profiles.active=secure` | TLS/Kerberos path placeholders |

Documentation snippet: `config/profiles/local.yaml`

## Security snippets

| File | Mode |
|------|------|
| `config/security/plaintext.yaml` | PLAINTEXT |
| `config/security/mtls.yaml` | MTLS with `${TRUSTSTORE_*}` / `${KEYSTORE_*}` |
| `config/security/gssapi-keytab.yaml` | SASL_SSL_GSSAPI with `${KEYTAB_PATH}` / `${KERBEROS_PRINCIPAL}` |

## Scenario snippets

| File | Focus |
|------|-------|
| `config/scenarios/no-delay.yaml` | Baseline |
| `config/scenarios/fixed-delay.yaml` | Fixed delay |
| `config/scenarios/variable-delay-uniform.yaml` | Uniform variable delay |
| `config/scenarios/variable-delay-normal.yaml` | Normal variable delay |
| `config/scenarios/end-offset.yaml` | END_OFFSET stop |
| `config/scenarios/idle-timeout.yaml` | IDLE_TIMEOUT stop |
| `config/scenarios/cooperative-rebalance.yaml` | COOPERATIVE_STICKY + multiple workers |
| `config/scenarios/seek-earliest.yaml` | Seek to earliest once per partition at run start |

## Expected output

After a successful run, inspect:

```
results/local-plaintext/
  records.csv
  polls.csv
  commits.csv
  rebalances.csv
  summary.json
```

See [output-formats.md](output-formats.md) for column and JSON field reference.
