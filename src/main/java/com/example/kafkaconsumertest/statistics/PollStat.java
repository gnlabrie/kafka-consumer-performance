package com.example.kafkaconsumertest.statistics;

import java.time.Instant;

/**
 * Immutable poll-cycle statistics for one worker.
 *
 * @param workerId          worker identifier
 * @param clientId          Kafka consumer client id
 * @param pollStartedAt     poll start timestamp (UTC)
 * @param pollCompletedAt   poll completion timestamp (UTC)
 * @param durationMs        poll duration in milliseconds
 * @param recordCount       number of records returned by the poll
 * @param empty             {@code true} when the poll returned no records
 */
public record PollStat(
        int workerId,
        String clientId,
        Instant pollStartedAt,
        Instant pollCompletedAt,
        long durationMs,
        int recordCount,
        boolean empty) {
}
