package com.example.kafkaconsumertest.offset;

import com.example.kafkaconsumertest.config.InitialOffsetPosition;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

/**
 * Seeks partitions to a configured starting position once per partition per run.
 *
 * <p>Shared across workers so a partition sought by one worker is not sought again when
 * reassigned mid-run. A new run creates a new seeker instance.
 */
public final class InitialOffsetSeeker {

    private final InitialOffsetPosition initialPosition;
    private final Set<TopicPartition> positionedPartitions = ConcurrentHashMap.newKeySet();

    /**
     * Creates a seeker for the configured initial offset position.
     *
     * @param initialPosition starting position policy
     */
    public InitialOffsetSeeker(final InitialOffsetPosition initialPosition) {
        this.initialPosition = Objects.requireNonNull(initialPosition, "initialPosition");
    }

    /**
     * Returns the configured initial position policy.
     *
     * @return initial position
     */
    public InitialOffsetPosition initialPosition() {
        return initialPosition;
    }

    /**
     * Seeks newly first-seen partitions when the policy is not {@link InitialOffsetPosition#COMMITTED}.
     *
     * @param consumer   worker-owned consumer (must be called on the consumer thread)
     * @param partitions partitions just assigned or manually assigned
     */
    public void applyIfNeeded(
            final KafkaConsumer<byte[], byte[]> consumer,
            final Collection<TopicPartition> partitions) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(partitions, "partitions");
        if (initialPosition == InitialOffsetPosition.COMMITTED || partitions.isEmpty()) {
            return;
        }

        final List<TopicPartition> toSeek = new ArrayList<>();
        for (final TopicPartition partition : partitions) {
            if (positionedPartitions.add(partition)) {
                toSeek.add(partition);
            }
        }
        if (toSeek.isEmpty()) {
            return;
        }

        if (initialPosition == InitialOffsetPosition.EARLIEST) {
            consumer.seekToBeginning(toSeek);
        } else {
            consumer.seekToEnd(toSeek);
        }
    }
}
