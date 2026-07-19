package com.example.kafkaconsumertest.statistics;

import com.example.kafkaconsumertest.rebalance.RebalanceEvent;
import com.example.kafkaconsumertest.rebalance.RebalanceEventType;
import java.time.Instant;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.kafka.common.TopicPartition;

/**
 * Immutable rebalance statistics derived from a {@link RebalanceEvent}.
 *
 * @param workerId                  worker identifier
 * @param clientId                  Kafka consumer client id
 * @param eventType                 rebalance event type
 * @param partitions                comma-separated {@code topic:partition} list
 * @param startedAt                 callback start timestamp (UTC)
 * @param completedAt               callback completion timestamp (UTC)
 * @param durationMs                callback duration in milliseconds
 * @param commitOnRevokeSuccess     present for revoke events when commit-on-revoke ran
 * @param error                     sanitized error when commit-on-revoke failed
 * @param timestamp                 row timestamp (UTC), typically {@code completedAt}
 */
public record RebalanceStat(
        int workerId,
        String clientId,
        RebalanceEventType eventType,
        String partitions,
        Instant startedAt,
        Instant completedAt,
        long durationMs,
        Optional<Boolean> commitOnRevokeSuccess,
        String error,
        Instant timestamp) {

    /**
     * Creates a statistics row from a rebalance event.
     *
     * @param event rebalance event emitted by the listener
     * @return immutable rebalance statistics row
     */
    public static RebalanceStat fromEvent(final RebalanceEvent event) {
        final String partitionList = event.partitions().stream()
                .map(RebalanceStat::formatPartition)
                .sorted()
                .collect(Collectors.joining(","));
        return new RebalanceStat(
                event.workerId(),
                event.clientId(),
                event.type(),
                partitionList,
                event.startedAt(),
                event.completedAt(),
                event.duration().toMillis(),
                event.commitOnRevokeSuccess(),
                ErrorSanitizer.sanitize(event.error().orElse(null)),
                event.completedAt());
    }

    private static String formatPartition(final TopicPartition partition) {
        return partition.topic() + ":" + partition.partition();
    }
}
