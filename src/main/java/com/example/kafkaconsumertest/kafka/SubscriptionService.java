package com.example.kafkaconsumertest.kafka;

import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.config.SubscriptionMode;
import com.example.kafkaconsumertest.config.TopicPartitionAssignment;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

/**
 * Applies topic subscription or explicit partition assignment to a consumer.
 */
public final class SubscriptionService {

    private final KafkaConsumerTestProperties properties;

    /**
     * Creates a subscription service for the configured subscription mode.
     *
     * @param properties root configuration
     */
    public SubscriptionService(final KafkaConsumerTestProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    /**
     * Subscribes or assigns partitions on the supplied consumer.
     *
     * @param consumer worker-owned consumer
     * @param rebalanceListener listener used for group subscription modes
     */
    public void apply(
            final KafkaConsumer<byte[], byte[]> consumer,
            final ConsumerRebalanceListener rebalanceListener) {
        Objects.requireNonNull(consumer, "consumer");
        final SubscriptionMode mode = properties.getSubscription().getMode();
        switch (mode) {
            case TOPICS -> consumer.subscribe(properties.getTopics().getTopics(), rebalanceListener);
            case PATTERN -> consumer.subscribe(
                    Pattern.compile(properties.getTopics().getTopicPattern()),
                    rebalanceListener);
            case ASSIGN -> consumer.assign(toTopicPartitions(properties.getTopics().getAssignments()));
            default -> throw new IllegalStateException("Unsupported subscription mode: " + mode);
        }
    }

    private static List<TopicPartition> toTopicPartitions(final List<TopicPartitionAssignment> assignments) {
        final List<TopicPartition> partitions = new ArrayList<>(assignments.size());
        for (TopicPartitionAssignment assignment : assignments) {
            partitions.add(new TopicPartition(assignment.getTopic(), assignment.getPartition()));
        }
        return partitions;
    }
}
