package com.example.kafkaconsumertest.rebalance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TrackingRebalanceListenerTest {

    private static final TopicPartition PARTITION_ONE = new TopicPartition("metrics", 0);
    private static final TopicPartition PARTITION_TWO = new TopicPartition("metrics", 1);

    @Mock
    private CommitOnRevokeHandler commitOnRevokeHandler;

    private List<RebalanceEvent> events;
    private TrackingRebalanceListener listener;

    @BeforeEach
    void setUp() {
        events = new ArrayList<>();
        listener = new TrackingRebalanceListener(2, "worker-2-client", events::add, commitOnRevokeHandler);
    }

    @Test
    void recordsAssignedPartitions() {
        listener.onPartitionsAssigned(List.of(PARTITION_ONE, PARTITION_TWO));

        assertThat(events).hasSize(1);
        RebalanceEvent event = events.getFirst();
        assertThat(event.type()).isEqualTo(RebalanceEventType.ASSIGNED);
        assertThat(event.workerId()).isEqualTo(2);
        assertThat(event.clientId()).isEqualTo("worker-2-client");
        assertThat(event.partitions()).containsExactly(PARTITION_ONE, PARTITION_TWO);
        assertThat(event.duration()).isNotNull();
        assertThat(event.commitOnRevokeSuccess()).isEmpty();
        assertThat(event.error()).isEmpty();
    }

    @Test
    void recordsRevokeWithSuccessfulCommitOnRevoke() {
        when(commitOnRevokeHandler.commitOnRevoke(List.of(PARTITION_ONE))).thenReturn(true);

        listener.onPartitionsRevoked(List.of(PARTITION_ONE));

        RebalanceEvent event = events.getFirst();
        assertThat(event.type()).isEqualTo(RebalanceEventType.REVOKED);
        assertThat(event.commitOnRevokeSuccess()).contains(true);
        assertThat(event.error()).isEmpty();
        verify(commitOnRevokeHandler).commitOnRevoke(List.of(PARTITION_ONE));
    }

    @Test
    void recordsRevokeCommitFailure() {
        when(commitOnRevokeHandler.commitOnRevoke(any())).thenThrow(new RuntimeException("revoke commit failed"));

        listener.onPartitionsRevoked(List.of(PARTITION_TWO));

        RebalanceEvent event = events.getFirst();
        assertThat(event.type()).isEqualTo(RebalanceEventType.REVOKED);
        assertThat(event.commitOnRevokeSuccess()).contains(false);
        assertThat(event.error()).contains("revoke commit failed");
    }

    @Test
    void recordsLostPartitionsWithoutCommitOnRevoke() {
        TrackingRebalanceListener lostListener =
                new TrackingRebalanceListener(0, "worker-0-client", events::add);

        lostListener.onPartitionsLost(List.of(PARTITION_TWO));

        RebalanceEvent event = events.getFirst();
        assertThat(event.type()).isEqualTo(RebalanceEventType.LOST);
        assertThat(event.commitOnRevokeSuccess()).isEmpty();
        verify(commitOnRevokeHandler, never()).commitOnRevoke(any());
    }

    @Test
    void skipsCommitOnRevokeWhenNoHandlerConfigured() {
        TrackingRebalanceListener revokeListener =
                new TrackingRebalanceListener(1, "worker-1-client", events::add);

        revokeListener.onPartitionsRevoked(List.of(PARTITION_ONE));

        RebalanceEvent event = events.getFirst();
        assertThat(event.type()).isEqualTo(RebalanceEventType.REVOKED);
        assertThat(event.commitOnRevokeSuccess()).isEmpty();
    }
}
