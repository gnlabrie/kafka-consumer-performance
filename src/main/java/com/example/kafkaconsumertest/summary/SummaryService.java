package com.example.kafkaconsumertest.summary;

import com.example.kafkaconsumertest.config.EffectiveConfigRenderer;
import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.statistics.AggregateCounters;
import com.example.kafkaconsumertest.statistics.DroppedStatistics;
import com.example.kafkaconsumertest.statistics.HdrLatencyTracker;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Builds and writes run summaries from runtime statistics.
 */
public final class SummaryService {

    private final EffectiveConfigRenderer configRenderer;
    private final JsonSummaryWriter jsonSummaryWriter;

    /**
     * Creates a summary service with default writers.
     */
    public SummaryService() {
        this(new EffectiveConfigRenderer(), new JsonSummaryWriter());
    }

    /**
     * Creates a summary service with explicit collaborators.
     *
     * @param configRenderer    sanitized configuration renderer
     * @param jsonSummaryWriter JSON summary writer
     */
    public SummaryService(
            final EffectiveConfigRenderer configRenderer,
            final JsonSummaryWriter jsonSummaryWriter) {
        this.configRenderer = configRenderer;
        this.jsonSummaryWriter = jsonSummaryWriter;
    }

    /**
     * Builds a run summary from collected runtime statistics.
     *
     * @param properties            application properties
     * @param aggregateCounters     aggregate counters
     * @param latencyTracker        processing latency tracker
     * @param droppedStatistics     dropped statistics holder
     * @param outputFiles           output filenames mapped to paths
     * @param startedAt             run start timestamp
     * @param completedAt           run completion timestamp
     * @param failed                {@code true} when the run failed
     * @param workerAssignments     worker partition assignments
     * @param pollCount             total poll events
     * @param emptyPollCount        empty poll events
     * @param commitCount           total commit events
     * @param successfulCommitCount successful commits
     * @param failedCommitCount     failed commits
     * @param rebalanceCounts       rebalance counts by type
     * @return immutable run summary
     */
    public RunSummary buildSummary(
            final KafkaConsumerTestProperties properties,
            final AggregateCounters aggregateCounters,
            final HdrLatencyTracker latencyTracker,
            final DroppedStatistics droppedStatistics,
            final Map<String, Path> outputFiles,
            final Instant startedAt,
            final Instant completedAt,
            final boolean failed,
            final Map<Integer, List<String>> workerAssignments,
            final long pollCount,
            final long emptyPollCount,
            final long commitCount,
            final long successfulCommitCount,
            final long failedCommitCount,
            final Map<String, Long> rebalanceCounts) {
        final AggregateCounters.CounterSnapshot global = aggregateCounters.globalSnapshot();
        final Map<Integer, AggregateCounters.CounterSnapshot> workers =
                Map.copyOf(aggregateCounters.workerSnapshots());
        final Map<String, AggregateCounters.CounterSnapshot> topics =
                Map.copyOf(aggregateCounters.topicSnapshots());
        final Map<AggregateCounters.PartitionKey, AggregateCounters.CounterSnapshot> partitions =
                Map.copyOf(aggregateCounters.partitionSnapshots());
        final List<String> reconciliationIssues = SummaryReconciler.reconcile(global, workers, partitions);
        final DroppedStatistics.Snapshot droppedSnapshot = droppedStatistics.snapshot();
        final RunStatus status = determineStatus(failed, droppedSnapshot, reconciliationIssues);
        final Duration duration = Duration.between(startedAt, completedAt);
        final double elapsedSeconds = Math.max(duration.toMillis(), 1L) / 1000.0d;
        final double recordsPerSecond = global.processed() / elapsedSeconds;
        final double bytesPerSecond = global.bytes() / elapsedSeconds;

        return new RunSummary(
                status,
                startedAt,
                completedAt,
                duration,
                configRenderer.renderYaml(properties),
                Map.copyOf(outputFiles),
                global,
                workers,
                topics,
                partitions,
                latencyTracker.snapshot(),
                pollCount,
                emptyPollCount,
                commitCount,
                successfulCommitCount,
                failedCommitCount,
                Map.copyOf(rebalanceCounts),
                Map.copyOf(workerAssignments),
                droppedSnapshot,
                reconciliationIssues,
                recordsPerSecond,
                bytesPerSecond);
    }

    /**
     * Writes console and JSON summaries according to configuration.
     *
     * @param summary    run summary
     * @param properties application properties
     * @throws IOException when JSON output fails
     */
    public void writeSummaries(final RunSummary summary, final KafkaConsumerTestProperties properties)
            throws IOException {
        if (properties.getSummary().isConsoleEnabled()) {
            ConsoleSummaryWriter.write(summary);
        }
        if (properties.getSummary().isJsonEnabled()) {
            final Path jsonPath = properties.getStatistics().getOutputDirectory()
                    .resolve(properties.getSummary().getJsonFilename());
            jsonSummaryWriter.write(summary, jsonPath);
        }
    }

    private RunStatus determineStatus(
            final boolean failed,
            final DroppedStatistics.Snapshot droppedSnapshot,
            final List<String> reconciliationIssues) {
        if (failed) {
            return RunStatus.FAILED;
        }
        if (droppedSnapshot.incomplete() || !reconciliationIssues.isEmpty()) {
            return RunStatus.INCOMPLETE;
        }
        return RunStatus.COMPLETED;
    }
}
