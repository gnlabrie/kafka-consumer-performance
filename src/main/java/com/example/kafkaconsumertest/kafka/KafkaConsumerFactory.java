package com.example.kafkaconsumertest.kafka;

import com.example.kafkaconsumertest.execution.WorkerId;

import java.util.Map;
import java.util.Objects;

import org.apache.kafka.clients.consumer.KafkaConsumer;

/**
 * Creates worker-owned {@link KafkaConsumer} instances with unique client identifiers.
 */
public final class KafkaConsumerFactory {

    private final ConsumerPropertiesFactory consumerPropertiesFactory;

    /**
     * Creates a factory using the supplied properties builder.
     *
     * @param consumerPropertiesFactory consumer property factory
     */
    public KafkaConsumerFactory(final ConsumerPropertiesFactory consumerPropertiesFactory) {
        this.consumerPropertiesFactory = Objects.requireNonNull(consumerPropertiesFactory, "consumerPropertiesFactory");
    }

    /**
     * Creates a new consumer for the given worker.
     *
     * @param workerId worker identifier
     * @return new byte-array consumer instance
     */
    public KafkaConsumer<byte[], byte[]> createConsumer(final WorkerId workerId) {
        final Map<String, Object> properties = consumerPropertiesFactory.build(workerId);
        return new KafkaConsumer<>(properties);
    }
}
