# Cursor / VS Code workflow

The repository includes `.vscode/` tasks and launch configurations for Java development on Windows, macOS, or Linux.

## Prerequisites

- JDK **21**
- Extension: **Extension Pack for Java** (see `.vscode/extensions.json`)

## Build and test tasks

Open the Command Palette → **Tasks: Run Task**:

| Task | Command |
|------|---------|
| **Maven: Clean Verify** (default build) | `./mvnw clean verify` |
| **Maven: Unit Tests** | `./mvnw test` |
| **Consumer: Validate Local Config** | `bin/validate-config.sh` with `local-plaintext.yaml` |
| **Consumer: Run Local** | `bin/kafka-consumer-test.sh` with `local-plaintext.yaml` |

On Windows, run the `.cmd` equivalents from a terminal or adapt task commands to `bin\kafka-consumer-test.cmd`.

## Launch configurations

`.vscode/launch.json` provides:

| Configuration | Purpose |
|---------------|---------|
| **Consumer Tool: Local PLAINTEXT** | Run with `config/runs/local-plaintext.yaml` |
| **Consumer Tool: Validate Config** | Validation mode |
| **Consumer Tool: Attach Remote JVM** | Attach to port 5005 |

Use **Run and Debug** (F5) after selecting a configuration.

## Remote debugging

### From scripts

```bash
KCT_DEBUG=true ./bin/kafka-consumer-test.sh config/runs/local-plaintext.yaml
```

Windows:

```cmd
set KCT_DEBUG=true
bin\kafka-consumer-test.cmd config\runs\local-plaintext.yaml
```

Then start **Consumer Tool: Attach Remote JVM** (port **5005**).

### From Maven

```bash
./mvnw spring-boot:run \
  -Dspring-boot.run.jvmArguments="-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005" \
  -Dspring-boot.run.arguments="--spring.config.additional-location=file:config/runs/local-plaintext.yaml"
```

## Editing configuration

1. Start from a run file in `config/runs/`.
2. Validate before connecting to Kafka: **Consumer Tool: Validate Config** or `bin/validate-config.cmd`.
3. Show merged settings: `bin/show-effective-config.cmd config/runs/local-plaintext.yaml`.
4. Use fictional placeholders (`broker.example.test`, `${TRUSTSTORE_PASSWORD}`) until real values are injected via environment variables.

## Cursor Agent context

- Project rules: `.cursor/rules/` and `AGENTS.md`
- Architecture and property reference: `docs/architecture.md`, `docs/configuration.md`

## Results in the IDE

Run output and CSV files land under the configured `statistics.output-directory` (for example `results/local-plaintext/`). Open CSV files in the editor or an external viewer; do not commit generated results.
