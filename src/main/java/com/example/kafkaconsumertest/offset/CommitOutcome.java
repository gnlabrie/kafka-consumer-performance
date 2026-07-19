package com.example.kafkaconsumertest.offset;

import java.util.Set;
import org.apache.kafka.common.TopicPartition;

/**
 * Result of a synchronous or asynchronous offset commit attempt.
 *
 * @param async           {@code true} for asynchronous commits
 * @param success         {@code true} when the commit completed without error
 * @param partitions      partitions included in the commit request
 * @param durationNanos   elapsed time for synchronous commits, or send time for async hand-off
 * @param errorMessage    sanitized failure message when {@code success} is {@code false}
 * @param generation      monotonic generation used to detect stale async callbacks
 */
public record CommitOutcome(
        boolean async,
        boolean success,
        Set<TopicPartition> partitions,
        long durationNanos,
        String errorMessage,
        long generation) {
}
