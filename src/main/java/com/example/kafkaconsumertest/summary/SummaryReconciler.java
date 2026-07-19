package com.example.kafkaconsumertest.summary;

import com.example.kafkaconsumertest.statistics.AggregateCounters;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Verifies that global, worker, and partition totals reconcile.
 */
public final class SummaryReconciler {

    private SummaryReconciler() {
    }

    /**
     * Compares global totals with the sum of worker and partition counters.
     *
     * @param global      global counter snapshot
     * @param workers     worker counter snapshots
     * @param partitions  partition counter snapshots
     * @return reconciliation issues, empty when totals match
     */
    public static List<String> reconcile(
            final AggregateCounters.CounterSnapshot global,
            final Map<Integer, AggregateCounters.CounterSnapshot> workers,
            final Map<AggregateCounters.PartitionKey, AggregateCounters.CounterSnapshot> partitions) {
        final List<String> issues = new ArrayList<>();
        final AggregateCounters.CounterSnapshot workerTotals = sumSnapshots(workers.values());
        final AggregateCounters.CounterSnapshot partitionTotals = sumSnapshots(partitions.values());

        compareMetric(issues, "received", global.received(), workerTotals.received(), partitionTotals.received());
        compareMetric(issues, "processed", global.processed(), workerTotals.processed(), partitionTotals.processed());
        compareMetric(issues, "failed", global.failed(), workerTotals.failed(), partitionTotals.failed());
        compareMetric(issues, "bytes", global.bytes(), workerTotals.bytes(), partitionTotals.bytes());
        return List.copyOf(issues);
    }

    private static AggregateCounters.CounterSnapshot sumSnapshots(
            final Iterable<AggregateCounters.CounterSnapshot> snapshots) {
        long received = 0;
        long processed = 0;
        long failed = 0;
        long bytes = 0;
        for (final AggregateCounters.CounterSnapshot snapshot : snapshots) {
            received += snapshot.received();
            processed += snapshot.processed();
            failed += snapshot.failed();
            bytes += snapshot.bytes();
        }
        return new AggregateCounters.CounterSnapshot(received, processed, failed, bytes);
    }

    private static void compareMetric(
            final List<String> issues,
            final String metric,
            final long globalValue,
            final long workerSum,
            final long partitionSum) {
        if (globalValue != workerSum) {
            issues.add("global " + metric + " (" + globalValue + ") != worker sum (" + workerSum + ")");
        }
        if (globalValue != partitionSum) {
            issues.add("global " + metric + " (" + globalValue + ") != partition sum (" + partitionSum + ")");
        }
    }
}
