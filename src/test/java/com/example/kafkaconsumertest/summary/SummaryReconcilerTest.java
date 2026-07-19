package com.example.kafkaconsumertest.summary;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.kafkaconsumertest.statistics.AggregateCounters;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SummaryReconcilerTest {

    @Test
    void reconcileReturnsNoIssuesWhenTotalsMatch() {
        final AggregateCounters.CounterSnapshot global =
                new AggregateCounters.CounterSnapshot(10, 9, 1, 100);
        final Map<Integer, AggregateCounters.CounterSnapshot> workers = Map.of(
                0, new AggregateCounters.CounterSnapshot(6, 5, 1, 60),
                1, new AggregateCounters.CounterSnapshot(4, 4, 0, 40));
        final Map<AggregateCounters.PartitionKey, AggregateCounters.CounterSnapshot> partitions = Map.of(
                new AggregateCounters.PartitionKey("topic-a", 0),
                        new AggregateCounters.CounterSnapshot(5, 5, 0, 50),
                new AggregateCounters.PartitionKey("topic-a", 1),
                        new AggregateCounters.CounterSnapshot(5, 4, 1, 50));

        assertThat(SummaryReconciler.reconcile(global, workers, partitions)).isEmpty();
    }

    @Test
    void reconcileReportsWorkerAndPartitionMismatches() {
        final AggregateCounters.CounterSnapshot global =
                new AggregateCounters.CounterSnapshot(10, 9, 1, 100);
        final Map<Integer, AggregateCounters.CounterSnapshot> workers = Map.of(
                0, new AggregateCounters.CounterSnapshot(6, 5, 1, 60));
        final Map<AggregateCounters.PartitionKey, AggregateCounters.CounterSnapshot> partitions = Map.of(
                new AggregateCounters.PartitionKey("topic-a", 0),
                        new AggregateCounters.CounterSnapshot(4, 4, 0, 40));

        final List<String> issues = SummaryReconciler.reconcile(global, workers, partitions);

        assertThat(issues).contains(
                "global received (10) != worker sum (6)",
                "global received (10) != partition sum (4)",
                "global processed (9) != worker sum (5)",
                "global processed (9) != partition sum (4)",
                "global failed (1) != partition sum (0)",
                "global bytes (100) != worker sum (60)",
                "global bytes (100) != partition sum (40)");
    }
}
