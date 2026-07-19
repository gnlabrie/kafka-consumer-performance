package com.example.kafkaconsumertest.execution;

import com.example.kafkaconsumertest.config.ConfigurationValidator;
import com.example.kafkaconsumertest.config.ConfigurationValidationException;
import com.example.kafkaconsumertest.config.EffectiveConfigRenderer;
import com.example.kafkaconsumertest.config.ExecutionMode;
import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.config.ValidationResult;
import com.example.kafkaconsumertest.statistics.AggregateCounters;
import com.example.kafkaconsumertest.statistics.DroppedStatistics;
import com.example.kafkaconsumertest.statistics.HdrLatencyTracker;
import com.example.kafkaconsumertest.statistics.StatisticsService;
import com.example.kafkaconsumertest.statistics.StatisticsSink;
import com.example.kafkaconsumertest.summary.RunSummary;
import com.example.kafkaconsumertest.summary.SummaryService;

import java.io.IOException;
import java.nio.file.Files;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * Dispatches execution based on configured {@link ExecutionMode}.
 */
@Component
public final class RunExecutor implements ApplicationRunner {

    private final KafkaConsumerTestProperties properties;
    private final ConfigurationValidator configurationValidator;
    private final EffectiveConfigRenderer effectiveConfigRenderer;
    private final ConsumerRunCoordinator consumerRunCoordinator;
    private final StatisticsSink statisticsSink;
    private final SummaryService summaryService;
    private final DroppedStatistics droppedStatistics;

    private int exitCode;

    /**
     * Creates the application runner.
     */
    public RunExecutor(
            final KafkaConsumerTestProperties properties,
            final ConfigurationValidator configurationValidator,
            final EffectiveConfigRenderer effectiveConfigRenderer,
            final ConsumerRunCoordinator consumerRunCoordinator,
            final StatisticsSink statisticsSink,
            final SummaryService summaryService,
            final DroppedStatistics droppedStatistics) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.configurationValidator = Objects.requireNonNull(configurationValidator, "configurationValidator");
        this.effectiveConfigRenderer = Objects.requireNonNull(effectiveConfigRenderer, "effectiveConfigRenderer");
        this.consumerRunCoordinator = Objects.requireNonNull(consumerRunCoordinator, "consumerRunCoordinator");
        this.statisticsSink = Objects.requireNonNull(statisticsSink, "statisticsSink");
        this.summaryService = Objects.requireNonNull(summaryService, "summaryService");
        this.droppedStatistics = Objects.requireNonNull(droppedStatistics, "droppedStatistics");
    }

    /**
     * Returns the process exit code from the last execution.
     *
     * @return exit code
     */
    public int exitCode() {
        return exitCode;
    }

    @Override
    public void run(final ApplicationArguments args) {
        exitCode = switch (properties.getExecutionMode()) {
            case VALIDATE -> executeValidate();
            case SHOW_EFFECTIVE_CONFIG -> executeShowEffectiveConfig();
            case RUN -> executeRun();
        };
    }

    private int executeValidate() {
        final ValidationResult result = configurationValidator.validate(properties);
        if (result.isValid()) {
            System.out.println("Configuration validation succeeded.");
            result.warnings().forEach(warning -> System.out.println("WARN: " + warning));
            return 0;
        }
        result.errors().forEach(error -> System.err.println("ERROR: " + error));
        return 1;
    }

    private int executeShowEffectiveConfig() {
        System.out.println(effectiveConfigRenderer.renderYaml(properties));
        return 0;
    }

    private int executeRun() {
        try {
            configurationValidator.validateOrThrow(properties);
        } catch (ConfigurationValidationException exception) {
            exception.getErrors().forEach(error -> System.err.println("ERROR: " + error));
            return 1;
        }

        if (properties.getStatistics().isEnabled()) {
            try {
                Files.createDirectories(properties.getStatistics().getOutputDirectory());
            } catch (IOException ioException) {
                System.err.println("Failed to create statistics output directory: " + ioException.getMessage());
                return 1;
            }
        }

        if (statisticsSink instanceof StatisticsService statisticsService) {
            try {
                statisticsService.start(properties.getStatistics().isEnabled());
            } catch (IOException ioException) {
                System.err.println("Failed to start statistics writers: " + ioException.getMessage());
                return 1;
            }
        }

        final Instant startedAt = Instant.now();
        int runExitCode = 1;
        try {
            runExitCode = consumerRunCoordinator.run();
            return runExitCode;
        } finally {
            if (statisticsSink instanceof StatisticsService statisticsService) {
                statisticsService.close();
            }
            writeSummary(startedAt, Instant.now(), runExitCode != 0);
        }
    }

    private void writeSummary(final Instant startedAt, final Instant completedAt, final boolean failed) {
        final AggregateCounters counters;
        final HdrLatencyTracker latencyTracker;
        final Map<String, java.nio.file.Path> outputFiles;
        long polls = 0L;
        long emptyPolls = 0L;
        long commits = 0L;
        long successfulCommits = 0L;
        long failedCommits = 0L;
        Map<String, Long> rebalances = Map.of();
        if (statisticsSink instanceof StatisticsService statisticsService) {
            counters = statisticsService.aggregateCounters();
            latencyTracker = statisticsService.latencyTracker();
            outputFiles = statisticsService.outputFilePaths();
            polls = statisticsService.pollCount();
            emptyPolls = statisticsService.emptyPollCount();
            commits = statisticsService.commitCount();
            successfulCommits = statisticsService.successfulCommitCount();
            failedCommits = statisticsService.failedCommitCount();
            rebalances = statisticsService.rebalanceCounts();
        } else {
            counters = new AggregateCounters();
            latencyTracker = new HdrLatencyTracker();
            outputFiles = Map.of();
        }
        try {
            final RunSummary summary = summaryService.buildSummary(
                    properties,
                    counters,
                    latencyTracker,
                    droppedStatistics,
                    outputFiles,
                    startedAt,
                    completedAt,
                    failed,
                    Map.of(),
                    polls,
                    emptyPolls,
                    commits,
                    successfulCommits,
                    failedCommits,
                    rebalances);
            summaryService.writeSummaries(summary, properties);
        } catch (IOException ioException) {
            System.err.println("Failed to write summary: " + ioException.getMessage());
        }
    }
}
