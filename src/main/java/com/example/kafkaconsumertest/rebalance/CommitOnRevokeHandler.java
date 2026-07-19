package com.example.kafkaconsumertest.rebalance;

import java.util.Collection;
import org.apache.kafka.common.TopicPartition;

/**
 * Performs a synchronous commit of processed offsets when partitions are revoked.
 */
@FunctionalInterface
public interface CommitOnRevokeHandler {

    /**
     * Commits processed offsets for revoked partitions.
     *
     * @param revokedPartitions partitions being revoked
     * @return {@code true} when commit succeeded, {@code false} when commit failed without throwing
     * @throws RuntimeException when commit fails and should be recorded as an error
     */
    boolean commitOnRevoke(Collection<TopicPartition> revokedPartitions);
}
