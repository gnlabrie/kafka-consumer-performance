package com.example.kafkaconsumertest.util;

import java.nio.charset.StandardCharsets;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/**
 * Reads optional producer test headers from consumer records.
 */
public final class ProducerHeaderReader {

    private ProducerHeaderReader() {
    }

    /**
     * Reads producer header values when header capture is enabled.
     *
     * @param record  consumer record
     * @param enabled whether producer headers should be captured
     * @return parsed producer header values
     */
    public static ProducerHeaders read(final ConsumerRecord<byte[], byte[]> record, final boolean enabled) {
        if (!enabled) {
            return ProducerHeaders.empty();
        }
        final Optional<Long> createdAtEpochMs = readLongHeader(record, ProducerHeaderNames.CREATED_AT_EPOCH_MS);
        final Optional<Long> sequence = readLongHeader(record, ProducerHeaderNames.SEQUENCE_NUMBER);
        final Optional<String> runId = readStringHeader(record, ProducerHeaderNames.RUN_ID);
        return new ProducerHeaders(createdAtEpochMs, sequence, runId);
    }

    private static Optional<Long> readLongHeader(final ConsumerRecord<byte[], byte[]> record, final String name) {
        final Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(Long.parseLong(new String(header.value(), StandardCharsets.UTF_8)));
        } catch (NumberFormatException exception) {
            return Optional.empty();
        }
    }

    private static Optional<String> readStringHeader(final ConsumerRecord<byte[], byte[]> record, final String name) {
        final Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            return Optional.empty();
        }
        return Optional.of(new String(header.value(), StandardCharsets.UTF_8));
    }

    /**
     * Parsed producer header values from a consumer record.
     *
     * @param createdAtEpochMs optional producer creation epoch milliseconds
     * @param sequence         optional producer sequence number
     * @param runId            optional producer run identifier
     */
    public record ProducerHeaders(
            Optional<Long> createdAtEpochMs,
            Optional<Long> sequence,
            Optional<String> runId) {

        /**
         * @return empty producer headers
         */
        public static ProducerHeaders empty() {
            return new ProducerHeaders(Optional.empty(), Optional.empty(), Optional.empty());
        }
    }
}
