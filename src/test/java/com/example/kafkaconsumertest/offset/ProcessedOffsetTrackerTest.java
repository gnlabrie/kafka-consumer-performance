package com.example.kafkaconsumertest.offset;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ProcessedOffsetTrackerTest {

    private static final TopicPartition PARTITION_ONE = new TopicPartition("orders", 0);
    private static final TopicPartition PARTITION_TWO = new TopicPartition("orders", 1);

    private ProcessedOffsetTracker tracker;

    @BeforeEach
    void setUp() {
        tracker = new ProcessedOffsetTracker();
    }

    @Test
    void offsetsToCommitReturnsEmptyWhenNothingProcessed() {
        assertThat(tracker.offsetsToCommit()).isEmpty();
    }

    @Test
    void markProcessedTracksHighestOffsetPerPartition() {
        tracker.markProcessed(PARTITION_ONE, 10L);
        tracker.markProcessed(PARTITION_ONE, 7L);
        tracker.markProcessed(PARTITION_TWO, 3L);

        assertThat(tracker.offsetsToCommit())
                .containsEntry(PARTITION_ONE, new OffsetAndMetadata(11L))
                .containsEntry(PARTITION_TWO, new OffsetAndMetadata(4L));
    }

    @Test
    void clearRemovesRevokedPartitions() {
        tracker.markProcessed(PARTITION_ONE, 5L);
        tracker.markProcessed(PARTITION_TWO, 8L);

        tracker.clear(List.of(PARTITION_ONE));

        assertThat(tracker.offsetsToCommit())
                .containsOnlyKeys(PARTITION_TWO)
                .containsEntry(PARTITION_TWO, new OffsetAndMetadata(9L));
    }
}
