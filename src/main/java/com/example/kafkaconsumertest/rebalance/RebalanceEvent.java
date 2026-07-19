package com.example.kafkaconsumertest.rebalance;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Optional;
import org.apache.kafka.common.TopicPartition;

/**
 * Immutable rebalance event emitted by {@link TrackingRebalanceListener}.
 *
 * @param type                    rebalance event type
 * @param workerId                worker identifier
 * @param clientId                Kafka consumer client id
 * @param partitions              affected partitions
 * @param startedAt               callback start timestamp (UTC)
 * @param completedAt             callback completion timestamp (UTC)
 * @param duration                elapsed callback duration
 * @param commitOnRevokeSuccess   present for revoke events when commit-on-revoke is configured
 * @param error                   present when commit-on-revoke failed with an exception
 */
public record RebalanceEvent(
        RebalanceEventType type,
        int workerId,
        String clientId,
        Collection<TopicPartition> partitions,
        Instant startedAt,
        Instant completedAt,
        Duration duration,
        Optional<Boolean> commitOnRevokeSuccess,
        Optional<String> error) {
}
