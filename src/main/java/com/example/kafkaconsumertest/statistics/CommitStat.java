package com.example.kafkaconsumertest.statistics;

import java.time.Instant;

/**
 * Immutable offset commit statistics for one worker.
 *
 * @param workerId          worker identifier
 * @param clientId          Kafka consumer client id
 * @param async             {@code true} for asynchronous commits
 * @param success           {@code true} when the commit completed without error
 * @param partitionCount    number of partitions included in the commit
 * @param durationMs        commit duration in milliseconds
 * @param error             sanitized error message when the commit failed
 * @param generation        monotonic generation used to detect stale async callbacks
 * @param timestamp         commit event timestamp (UTC)
 */
public record CommitStat(
        int workerId,
        String clientId,
        boolean async,
        boolean success,
        int partitionCount,
        long durationMs,
        String error,
        long generation,
        Instant timestamp) {
}
