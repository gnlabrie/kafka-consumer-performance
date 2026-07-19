package com.example.kafkaconsumertest.statistics;

import java.time.Instant;
import java.util.Optional;

/**
 * Immutable per-record statistics emitted by a worker poll loop.
 *
 * @param workerId                  worker identifier
 * @param clientId                  Kafka consumer client id
 * @param groupId                   consumer group id
 * @param topic                     record topic
 * @param partition                 record partition
 * @param offset                    record offset
 * @param kafkaTimestamp            broker record timestamp
 * @param pollStartedAt             poll start timestamp (UTC)
 * @param pollCompletedAt           poll completion timestamp (UTC)
 * @param processingStartedAt       processing start timestamp (UTC)
 * @param processingCompletedAt     processing completion timestamp (UTC)
 * @param configuredDelayMs         configured processing delay in milliseconds
 * @param actualDelayMs             measured processing delay in milliseconds
 * @param keySize                   serialized key size in bytes
 * @param valueSize                 serialized value size in bytes
 * @param success                   whether processing succeeded
 * @param error                     sanitized error message when processing failed
 * @param producerCreatedAtEpochMs  optional producer header timestamp
 * @param producerSequence          optional producer sequence number
 * @param producerRunId             optional producer run identifier
 * @param endToEndLatencyMs         optional end-to-end latency in milliseconds
 */
public record RecordStat(
        int workerId,
        String clientId,
        String groupId,
        String topic,
        int partition,
        long offset,
        Instant kafkaTimestamp,
        Instant pollStartedAt,
        Instant pollCompletedAt,
        Instant processingStartedAt,
        Instant processingCompletedAt,
        long configuredDelayMs,
        long actualDelayMs,
        int keySize,
        int valueSize,
        boolean success,
        String error,
        Optional<Long> producerCreatedAtEpochMs,
        Optional<Long> producerSequence,
        Optional<String> producerRunId,
        Optional<Long> endToEndLatencyMs) {
}
