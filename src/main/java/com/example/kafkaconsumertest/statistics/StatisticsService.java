package com.example.kafkaconsumertest.statistics;

import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.rebalance.RebalanceEvent;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Coordinates bounded statistics queues and dedicated CSV writers.
 */
public final class StatisticsService implements StatisticsSink, AutoCloseable {

    public static final String RECORDS_FILENAME = "records.csv";
    public static final String POLLS_FILENAME = "polls.csv";
    public static final String COMMITS_FILENAME = "commits.csv";
    public static final String REBALANCES_FILENAME = "rebalances.csv";

    private final StatisticsQueues queues;
    private final DroppedStatistics droppedStatistics;
    private final AggregateCounters aggregateCounters;
    private final HdrLatencyTracker latencyTracker;
    private final AtomicLong pollCount = new AtomicLong();
    private final AtomicLong emptyPollCount = new AtomicLong();
    private final AtomicLong commitCount = new AtomicLong();
    private final AtomicLong successfulCommitCount = new AtomicLong();
    private final AtomicLong failedCommitCount = new AtomicLong();
    private final ConcurrentMap<String, AtomicLong> rebalanceCounts = new ConcurrentHashMap<>();
    private final Runnable shutdownRequest;
    private final RecordCsvWriter recordWriter;
    private final PollCsvWriter pollWriter;
    private final CommitCsvWriter commitWriter;
    private final RebalanceCsvWriter rebalanceWriter;
    private final Map<String, Path> outputPaths;

    /**
     * Creates a statistics service from configuration.
     *
     * @param properties        application properties
     * @param droppedStatistics drop counter holder
     * @param shutdownRequest   invoked on queue overflow when configured
     */
    public StatisticsService(
            final KafkaConsumerTestProperties properties,
            final DroppedStatistics droppedStatistics,
            final Runnable shutdownRequest) {
        this.droppedStatistics = droppedStatistics;
        this.aggregateCounters = new AggregateCounters();
        this.latencyTracker = new HdrLatencyTracker();
        this.shutdownRequest = shutdownRequest;
        final KafkaConsumerTestProperties.StatisticsProperties statistics = properties.getStatistics();
        this.queues = new StatisticsQueues(
                statistics.getQueueCapacity(),
                droppedStatistics,
                ignored -> {
                    if (statistics.isShutdownOnOverflow()) {
                        requestShutdown("statistics queue overflow");
                    }
                });
        final Path outputDirectory = statistics.getOutputDirectory();
        this.outputPaths = Map.of(
                RECORDS_FILENAME, outputDirectory.resolve(RECORDS_FILENAME),
                POLLS_FILENAME, outputDirectory.resolve(POLLS_FILENAME),
                COMMITS_FILENAME, outputDirectory.resolve(COMMITS_FILENAME),
                REBALANCES_FILENAME, outputDirectory.resolve(REBALANCES_FILENAME));
        this.recordWriter = new RecordCsvWriter(queues.recordQueue(), outputPaths.get(RECORDS_FILENAME));
        this.pollWriter = new PollCsvWriter(queues.pollQueue(), outputPaths.get(POLLS_FILENAME));
        this.commitWriter = new CommitCsvWriter(queues.commitQueue(), outputPaths.get(COMMITS_FILENAME));
        this.rebalanceWriter = new RebalanceCsvWriter(
                queues.rebalanceQueue(),
                outputPaths.get(REBALANCES_FILENAME));
    }

    /**
     * Starts all CSV writer threads when statistics are enabled.
     *
     * @param enabled whether CSV writers should be started
     * @throws IOException when an output file cannot be opened
     */
    public void start(final boolean enabled) throws IOException {
        if (!enabled) {
            return;
        }
        recordWriter.start();
        pollWriter.start();
        commitWriter.start();
        rebalanceWriter.start();
    }

    @Override
    public void offerRecord(final RecordStat stat) {
        aggregateCounters.recordReceived(
                stat.workerId(),
                stat.topic(),
                stat.partition(),
                stat.keySize(),
                stat.valueSize());
        if (stat.success()) {
            aggregateCounters.recordProcessed(stat.workerId(), stat.topic(), stat.partition());
        } else {
            aggregateCounters.recordFailed(stat.workerId(), stat.topic(), stat.partition());
        }
        latencyTracker.recordProcessingDurationMs(stat.actualDelayMs());
        queues.offerRecord(stat);
    }

    @Override
    public void offerPoll(final PollStat stat) {
        pollCount.incrementAndGet();
        if (stat.empty()) {
            emptyPollCount.incrementAndGet();
        }
        queues.offerPoll(stat);
    }

    @Override
    public void offerCommit(final CommitStat stat) {
        commitCount.incrementAndGet();
        if (stat.success()) {
            successfulCommitCount.incrementAndGet();
        } else {
            failedCommitCount.incrementAndGet();
        }
        queues.offerCommit(stat);
    }

    @Override
    public void offerRebalance(final RebalanceStat stat) {
        rebalanceCounts.computeIfAbsent(stat.eventType().name(), ignored -> new AtomicLong()).incrementAndGet();
        queues.offerRebalance(stat);
    }

    /**
     * @return aggregate record counters
     */
    public AggregateCounters aggregateCounters() {
        return aggregateCounters;
    }

    /**
     * @return processing latency tracker
     */
    public HdrLatencyTracker latencyTracker() {
        return latencyTracker;
    }

    /**
     * @return poll event count
     */
    public long pollCount() {
        return pollCount.get();
    }

    /**
     * @return empty poll count
     */
    public long emptyPollCount() {
        return emptyPollCount.get();
    }

    /**
     * @return commit event count
     */
    public long commitCount() {
        return commitCount.get();
    }

    /**
     * @return successful commit count
     */
    public long successfulCommitCount() {
        return successfulCommitCount.get();
    }

    /**
     * @return failed commit count
     */
    public long failedCommitCount() {
        return failedCommitCount.get();
    }

    /**
     * @return rebalance counts by event type
     */
    public Map<String, Long> rebalanceCounts() {
        final Map<String, Long> snapshot = new HashMap<>();
        rebalanceCounts.forEach((type, counter) -> snapshot.put(type, counter.get()));
        return Map.copyOf(snapshot);
    }

    @Override
    public void requestShutdown(final String reason) {
        if (shutdownRequest != null) {
            shutdownRequest.run();
        }
    }

    /**
     * Offers a rebalance-statistics row derived from a rebalance event.
     *
     * @param event rebalance event
     * @return {@code true} when the row was enqueued
     */
    public boolean offerRebalance(final RebalanceEvent event) {
        return queues.offerRebalance(RebalanceStat.fromEvent(event));
    }

    /**
     * Stops writers and flushes remaining queued rows.
     */
    public void flushAndClose() {
        recordWriter.stopAndFlush();
        pollWriter.stopAndFlush();
        commitWriter.stopAndFlush();
        rebalanceWriter.stopAndFlush();
    }

    /**
     * @return dropped-statistics counters
     */
    public DroppedStatistics droppedStatistics() {
        return droppedStatistics;
    }

    /**
     * @return immutable map of output filenames to absolute paths
     */
    public Map<String, Path> outputFilePaths() {
        return new LinkedHashMap<>(outputPaths);
    }

    @Override
    public void close() {
        flushAndClose();
    }
}
