# Configuration reference

All tool settings use the root prefix **`kafka-consumer-test`** with **kebab-case** keys in YAML.

Configuration layers (lowest to highest precedence for overlapping keys):

1. `src/main/resources/application.yaml` — packaged defaults
2. `src/main/resources/application-{profile}.yaml` — profile defaults (`local`, `secure`, …)
3. External run YAML passed via `--spring.config.additional-location=file:…`
4. Environment variables and limited Spring Boot standard overrides

## Top-level

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `execution-mode` | enum | `RUN` | `RUN`, `VALIDATE`, or `SHOW_EFFECTIVE_CONFIG` |

## `run`

| Property | Type | Description |
|----------|------|-------------|
| `name` | string | Run label in summaries |
| `description` | string | Free-text description |
| `tags` | list | Optional tags for filtering/reporting |

## `connection`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `bootstrap-servers` | list or comma-separated string | — | Broker addresses (required for `RUN`) |
| `client-id-prefix` | string | `kct` | Prefix; each worker gets `{prefix}-{workerId}` |

## `topics`

| Property | Type | Description |
|----------|------|-------------|
| `topics` | list | Topic names when `subscription.mode=TOPICS` |
| `topic-pattern` | string | Regex when `subscription.mode=PATTERN` |
| `assignments` | list | `{topic, partition}` entries when `subscription.mode=ASSIGN` |

## `group`

| Property | Type | Description |
|----------|------|-------------|
| `group-id` | string | Consumer group id (not used for `ASSIGN` mode) |

## `workers`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `count` | int | `1` | Number of worker threads / consumers |

## `security`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `mode` | enum | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `MTLS`, `SASL_PLAINTEXT_GSSAPI`, `SASL_SSL_GSSAPI` |
| `truststore-path` | path | — | Truststore for SSL/SASL_SSL |
| `truststore-password` | string | — | Truststore password |
| `keystore-path` | path | — | Client keystore for `MTLS` |
| `keystore-password` | string | — | Keystore password |
| `key-password` | string | — | Private key password (optional) |
| `endpoint-identification-algorithm` | string | `https` | Hostname verification (`https` or empty to disable) |
| `keytab-path` | path | — | Kerberos keytab |
| `principal` | string | — | Kerberos principal |
| `use-ticket-cache` | boolean | `false` | Use ticket cache instead of keytab |
| `service-name` | string | `kafka` | SASL Kerberos service name |
| `jaas-config` | string | — | Full JAAS config (overrides keytab/ticket-cache builder) |

Use `${ENV_VAR}` placeholders for secrets. See [authentication.md](authentication.md).

## `subscription`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `mode` | enum | `TOPICS` | `TOPICS`, `PATTERN`, or `ASSIGN` |
| `assignment-strategy` | enum | `RANGE` | `RANGE`, `ROUND_ROBIN`, `STICKY`, `COOPERATIVE_STICKY` |

## `consumer`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `max-poll-records` | int | `500` | `max.poll.records` |
| `max-poll-interval` | duration | `5m` | `max.poll.interval.ms` |
| `session-timeout` | duration | `45s` | `session.timeout.ms` |
| `heartbeat-interval` | duration | `3s` | `heartbeat.interval.ms` |
| `fetch-min-bytes` | data size | `1B` | `fetch.min.bytes` |
| `fetch-max-wait` | duration | `500ms` | `fetch.max.wait.ms` |
| `auto-offset-reset` | enum | `LATEST` | `EARLIEST` or `LATEST` |
| `enable-auto-commit` | boolean | `false` | Ignored when explicit commit mode is set |
| `additional-properties` | map | `{}` | Extra native consumer properties |

## `offsets`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `initial-position` | enum | `COMMITTED` | `COMMITTED` uses group offsets; `EARLIEST` / `LATEST` seek once per partition at first assignment in the run |

## `processing`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `mode` | enum | `NONE` | `NONE`, `FIXED`, `VARIABLE` |
| `scope` | enum | `PER_RECORD` | `PER_RECORD` or `PER_BATCH` |
| `fixed-delay` | duration | — | Required when `mode=FIXED` |
| `variable.min` | duration | — | Lower bound (clamped) |
| `variable.max` | duration | — | Upper bound (clamped) |
| `variable.mean` | duration | — | Normal distribution mean |
| `variable.std-dev` | duration | — | Normal distribution std dev |
| `variable.distribution` | enum | — | `UNIFORM`, `NORMAL`, or `EXPONENTIAL` |
| `variable.seed` | long | — | Optional deterministic seed |

## `commit`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `mode` | enum | `NONE` | See [offsets-and-commits.md](offsets-and-commits.md) |
| `interval` | duration | — | Required for `SYNC_INTERVAL` / `ASYNC_INTERVAL` |
| `commit-on-revoke` | boolean | `true` | Sync commit on partition revoke |
| `final-sync-commit` | boolean | `true` | Sync commit at run end |

Explicit commit modes require `enable.auto.commit=false`.

## `stop`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `mode` | enum | `DURATION` | `DURATION`, `RECORD_COUNT`, `IDLE_TIMEOUT`, `END_OFFSET`, `CONTINUOUS` |
| `duration` | duration | — | Required for `DURATION` |
| `record-count` | long | — | Required for `RECORD_COUNT` (global reservation) |
| `idle-timeout` | duration | — | Required for `IDLE_TIMEOUT` |
| `drain-current-batch` | boolean | `true` | Finish in-flight batch before stopping |

## `statistics`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `enabled` | boolean | `true` | Enable CSV collection |
| `output-directory` | path | `output` | Directory for CSV and summary JSON |
| `queue-capacity` | int | `100000` | Bounded queue size per stat type |
| `shutdown-on-overflow` | boolean | `true` | Request shutdown when a queue overflows |
| `capture-producer-headers` | boolean | `true` | Read optional `kpt-*` headers |

## `summary`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `console-enabled` | boolean | `true` | Print console summary |
| `json-enabled` | boolean | `true` | Write JSON summary |
| `json-filename` | string | `summary.json` | JSON file name under output directory |

## `validation`

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `poll-interval-risk-action` | enum | `WARN` | `IGNORE`, `WARN`, or `ERROR` when estimated batch processing exceeds `max.poll.interval.ms` |

Estimated batch duration:

```text
max.poll.records × maximum per-record delay
```

## Modular YAML layout

| Directory | Purpose |
|-----------|---------|
| `config/security/` | Security mode snippets |
| `config/scenarios/` | Processing, stop, and rebalance snippets |
| `config/runs/` | Full runnable scenarios combining imports |
| `config/profiles/` | Profile documentation (real profiles in `src/main/resources/`) |

Import snippets from a run file:

```yaml
spring:
  config:
    import:
      - optional:file:../security/plaintext.yaml
      - optional:file:../scenarios/no-delay.yaml
```

## Environment variable examples

```bash
export TRUSTSTORE_PATH=/etc/kafka/truststore.jks
export TRUSTSTORE_PASSWORD=change-me-truststore
export KEYSTORE_PATH=/etc/kafka/keystore.jks
export KEYSTORE_PASSWORD=change-me-keystore
export KEYTAB_PATH=/etc/kafka/kct.service.keytab
export KERBEROS_PRINCIPAL=kct/broker.example.test@EXAMPLE.TEST
```

Spring also maps `KAFKA_CONSUMER_TEST_CONNECTION_BOOTSTRAP_SERVERS` style variables to properties.
