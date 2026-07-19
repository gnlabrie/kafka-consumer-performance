# Testing

Quality gates are enforced in Maven. Do not disable Checkstyle, SpotBugs, JaCoCo, or Enforcer rules.

## Full verification

```bash
./mvnw clean verify
```

Windows:

```cmd
mvnw.cmd clean verify
```

This runs unit tests, integration tests (Testcontainers Kafka where applicable), Checkstyle, SpotBugs, ArchUnit package rules, and JaCoCo coverage checks.

## Targeted test runs

```bash
./mvnw test -Dtest=ConfigurationValidatorTest
./mvnw test -Dtest=WorkerIsolationTest
./mvnw test -Dtest=*Commit*
```

## Test categories

| Area | Example tests |
|------|----------------|
| Configuration | Property binding, cross-field validation, poll-interval risk |
| Processing | Delay clamping, deterministic seeds, interruptible sleep |
| Workers | One consumer per worker, isolation |
| Offsets/commits | Commit decisions, async stale callbacks |
| Rebalance | Listener tracking, revoke commit |
| Statistics | CSV headers/rows, queue overflow, sanitization |
| Summary | Reconciliation of global/worker/topic/partition totals |
| Architecture | ArchUnit package dependency rules |

## Integration testing

Testcontainers provides ephemeral Kafka brokers for integration tests. Docker must be available locally for those tests to run.

Asynchronous behavior uses **Awaitility**; temporary directories isolate CSV output in tests.

## Configuration testing workflow

1. Add or edit YAML under `config/`.
2. Validate without a cluster:

   ```bash
   bin/validate-config.sh config/runs/local-plaintext.yaml
   ```

3. Run unit tests touching validators:

   ```bash
   ./mvnw test -Dtest=ConfigurationValidatorTest
   ```

## CI expectations

- `./mvnw clean verify` must pass before merging.
- Do not commit generated `output/`, `results/`, or `*.csv` artifacts.
- Never commit credentials, keytabs, or keystores (see `.gitignore`).

## Adding tests for new behavior

1. Prefer focused unit tests with mocks for Kafka clients.
2. Use Testcontainers for broker-facing integration coverage.
3. Use temporary directories for CSV/summary output assertions.
4. Keep tests aligned with package boundaries enforced by ArchUnit.

See `AGENTS.md` for agent workflow expectations when changing production code.
