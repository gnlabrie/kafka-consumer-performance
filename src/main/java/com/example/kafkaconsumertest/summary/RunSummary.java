package com.example.kafkaconsumertest.summary;

import com.example.kafkaconsumertest.statistics.AggregateCounters;
import com.example.kafkaconsumertest.statistics.DroppedStatistics;
import com.example.kafkaconsumertest.statistics.HdrLatencyTracker;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Immutable aggregate summary for one consumer test run.
 *
 * @param status                  final run status
 * @param startedAt               run start timestamp (UTC)
 * @param completedAt             run completion timestamp (UTC)
 * @param duration                total run duration
 * @param configSnapshot          sanitized effective configuration
 * @param outputFiles             output filenames mapped to absolute paths
 * @param global                  global record counters
 * @param workers                 per-worker counter snapshots
 * @param topics                  per-topic counter snapshots
 * @param partitions              per-partition counter snapshots
 * @param processingLatency       processing latency percentiles
 * @param pollCount               total poll events recorded
 * @param emptyPollCount          number of empty polls
 * @param commitCount             total commit events recorded
 * @param successfulCommitCount   number of successful commits
 * @param failedCommitCount       number of failed commits
 * @param rebalanceCounts         rebalance event counts by type
 * @param workerAssignments       worker id to assigned partition list
 * @param droppedStatistics       dropped statistics snapshot
 * @param reconciliationIssues    reconciliation mismatches, if any
 * @param recordsPerSecond        average processed throughput
 * @param bytesPerSecond          average byte throughput
 */
public record RunSummary(
        RunStatus status,
        Instant startedAt,
        Instant completedAt,
        Duration duration,
        String configSnapshot,
        Map<String, Path> outputFiles,
        AggregateCounters.CounterSnapshot global,
        Map<Integer, AggregateCounters.CounterSnapshot> workers,
        Map<String, AggregateCounters.CounterSnapshot> topics,
        Map<AggregateCounters.PartitionKey, AggregateCounters.CounterSnapshot> partitions,
        HdrLatencyTracker.Snapshot processingLatency,
        long pollCount,
        long emptyPollCount,
        long commitCount,
        long successfulCommitCount,
        long failedCommitCount,
        Map<String, Long> rebalanceCounts,
        Map<Integer, List<String>> workerAssignments,
        DroppedStatistics.Snapshot droppedStatistics,
        List<String> reconciliationIssues,
        double recordsPerSecond,
        double bytesPerSecond) {
}
