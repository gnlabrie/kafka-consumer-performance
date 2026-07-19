package com.example.kafkaconsumertest.rebalance;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;

/**
 * Records rebalance callbacks and optionally commits processed offsets on partition revoke.
 *
 * <p>Callbacks remain short: work is delegated to {@link CommitOnRevokeHandler} and events are
 * handed off to the supplied consumer for asynchronous processing.
 */
public final class TrackingRebalanceListener implements ConsumerRebalanceListener {

    private final int workerId;
    private final String clientId;
    private final Consumer<RebalanceEvent> eventConsumer;
    private final CommitOnRevokeHandler commitOnRevokeHandler;

    /**
     * Creates a listener without commit-on-revoke handling.
     *
     * @param workerId      worker identifier
     * @param clientId      Kafka consumer client id
     * @param eventConsumer receives rebalance events for statistics recording
     */
    public TrackingRebalanceListener(
            final int workerId,
            final String clientId,
            final Consumer<RebalanceEvent> eventConsumer) {
        this(workerId, clientId, eventConsumer, null);
    }

    /**
     * Creates a listener with optional commit-on-revoke handling.
     *
     * @param workerId               worker identifier
     * @param clientId               Kafka consumer client id
     * @param eventConsumer          receives rebalance events for statistics recording
     * @param commitOnRevokeHandler  optional handler invoked on partition revoke
     */
    public TrackingRebalanceListener(
            final int workerId,
            final String clientId,
            final Consumer<RebalanceEvent> eventConsumer,
            final CommitOnRevokeHandler commitOnRevokeHandler) {
        this.workerId = workerId;
        this.clientId = Objects.requireNonNull(clientId, "clientId");
        this.eventConsumer = Objects.requireNonNull(eventConsumer, "eventConsumer");
        this.commitOnRevokeHandler = commitOnRevokeHandler;
    }

    @Override
    public void onPartitionsAssigned(final Collection<TopicPartition> partitions) {
        publishEvent(RebalanceEventType.ASSIGNED, partitions, Optional.empty(), Optional.empty());
    }

    @Override
    public void onPartitionsRevoked(final Collection<TopicPartition> partitions) {
        final Instant startedAt = Instant.now();
        Optional<Boolean> commitSuccess = Optional.empty();
        Optional<String> error = Optional.empty();

        if (commitOnRevokeHandler != null && !partitions.isEmpty()) {
            try {
                commitSuccess = Optional.of(commitOnRevokeHandler.commitOnRevoke(partitions));
            } catch (RuntimeException exception) {
                commitSuccess = Optional.of(false);
                error = Optional.ofNullable(exception.getMessage());
            }
        }

        publishEvent(
                RebalanceEventType.REVOKED,
                partitions,
                commitSuccess,
                error,
                startedAt);
    }

    @Override
    public void onPartitionsLost(final Collection<TopicPartition> partitions) {
        publishEvent(RebalanceEventType.LOST, partitions, Optional.empty(), Optional.empty());
    }

    private void publishEvent(
            final RebalanceEventType type,
            final Collection<TopicPartition> partitions,
            final Optional<Boolean> commitOnRevokeSuccess,
            final Optional<String> error) {
        publishEvent(type, partitions, commitOnRevokeSuccess, error, Instant.now());
    }

    private void publishEvent(
            final RebalanceEventType type,
            final Collection<TopicPartition> partitions,
            final Optional<Boolean> commitOnRevokeSuccess,
            final Optional<String> error,
            final Instant startedAt) {
        final Instant completedAt = Instant.now();
        eventConsumer.accept(new RebalanceEvent(
                type,
                workerId,
                clientId,
                List.copyOf(partitions),
                startedAt,
                completedAt,
                Duration.between(startedAt, completedAt),
                commitOnRevokeSuccess,
                error));
    }
}
