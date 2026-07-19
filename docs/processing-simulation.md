# Processing simulation

The tool simulates downstream processing time without modifying record payloads. Delays are measured with `System.nanoTime()` and applied with an interruptible sleeper so shutdown can proceed promptly.

## Modes

| Mode | YAML | Behavior |
|------|------|----------|
| `NONE` | `processing.mode: NONE` | No delay |
| `FIXED` | `processing.mode: FIXED` | Constant delay per record or batch |
| `VARIABLE` | `processing.mode: VARIABLE` | Random delay from a distribution |

## Scope

| Scope | Behavior |
|-------|----------|
| `PER_RECORD` | Delay applied after each record (default) |
| `PER_BATCH` | Single delay after all records in a poll batch |

Delay is always applied **after** `poll()` returns and **before** offset tracking/commit for that record.

## Fixed delay

```yaml
kafka-consumer-test:
  processing:
    mode: FIXED
    scope: PER_RECORD
    fixed-delay: 25ms
```

## Variable delay

Configure bounds and distribution under `processing.variable`:

| Distribution | Required fields | Notes |
|--------------|-----------------|-------|
| `UNIFORM` | `min`, `max` | Uniform in `[min, max]` |
| `NORMAL` | `min`, `max`, `mean`, `std-dev` | Gaussian, clamped to bounds |
| `EXPONENTIAL` | `min`, `max`, `mean` | Exponential, clamped to bounds |

Optional `seed` makes sequences reproducible across runs.

Example (uniform):

```yaml
kafka-consumer-test:
  processing:
    mode: VARIABLE
    scope: PER_RECORD
    variable:
      distribution: UNIFORM
      min: 5ms
      max: 50ms
      seed: 42
```

Example (normal):

```yaml
kafka-consumer-test:
  processing:
    mode: VARIABLE
    variable:
      distribution: NORMAL
      min: 5ms
      max: 100ms
      mean: 30ms
      std-dev: 10ms
      seed: 42
```

## Record statistics

Each processed record writes:

- `configured_delay_ms` — requested delay
- `actual_delay_ms` — measured sleep duration

Processing latency percentiles in the run summary use `actual_delay_ms`.

## Poll-interval interaction

Variable delays use **`max`** (and distribution-specific worst cases) when validating against `max.poll.interval.ms`. See [concurrency.md](concurrency.md).

## Example configs

| File | Scenario |
|------|----------|
| `config/scenarios/no-delay.yaml` | Baseline throughput |
| `config/scenarios/fixed-delay.yaml` | Fixed 25 ms |
| `config/scenarios/variable-delay-uniform.yaml` | Uniform 5–50 ms |
| `config/scenarios/variable-delay-normal.yaml` | Normal, clamped |
| `config/runs/local-fixed-delay.yaml` | Runnable fixed delay |
| `config/runs/local-variable-delay.yaml` | Runnable uniform delay |
