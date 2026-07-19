package com.example.kafkaconsumertest.offset;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;

/**
 * Wraps {@link KafkaConsumer} offset commits and records {@link CommitOutcome} values.
 *
 * <p>Each commit increments an internal generation counter. Async callbacks from older commits are
 * ignored so stale results cannot overwrite newer commit state.
 */
public final class OffsetCommitter {

    private final KafkaConsumer<byte[], byte[]> consumer;
    private final AtomicLong generation = new AtomicLong(0L);

    /**
     * Creates a committer for the given consumer.
     *
     * @param consumer worker-owned consumer used for commits
     */
    public OffsetCommitter(final KafkaConsumer<byte[], byte[]> consumer) {
        this.consumer = Objects.requireNonNull(consumer, "consumer");
    }

    /**
     * Performs a synchronous commit when offsets are present.
     *
     * @param offsets processed offsets to commit
     * @return commit outcome, or a skipped successful outcome when {@code offsets} is empty
     */
    public CommitOutcome syncCommit(final Map<TopicPartition, OffsetAndMetadata> offsets) {
        final Set<TopicPartition> partitions = Set.copyOf(offsets.keySet());
        if (partitions.isEmpty()) {
            return skippedOutcome(false, partitions);
        }

        final long commitGeneration = generation.incrementAndGet();
        final long startedAtNanos = System.nanoTime();
        try {
            consumer.commitSync(offsets);
            return new CommitOutcome(
                    false,
                    true,
                    partitions,
                    System.nanoTime() - startedAtNanos,
                    null,
                    commitGeneration);
        } catch (RuntimeException exception) {
            return new CommitOutcome(
                    false,
                    false,
                    partitions,
                    System.nanoTime() - startedAtNanos,
                    exception.getMessage(),
                    commitGeneration);
        }
    }

    /**
     * Starts an asynchronous commit when offsets are present.
     *
     * @param offsets  processed offsets to commit
     * @param callback invoked for non-stale async outcomes only
     * @return immediate hand-off outcome for the commit request
     */
    public CommitOutcome asyncCommit(
            final Map<TopicPartition, OffsetAndMetadata> offsets,
            final Consumer<CommitOutcome> callback) {
        Objects.requireNonNull(callback, "callback");
        final Set<TopicPartition> partitions = Set.copyOf(offsets.keySet());
        if (partitions.isEmpty()) {
            final CommitOutcome skipped = skippedOutcome(true, partitions);
            callback.accept(skipped);
            return skipped;
        }

        final long commitGeneration = generation.incrementAndGet();
        final long startedAtNanos = System.nanoTime();
        final OffsetCommitCallback commitCallback = (committedOffsets, exception) -> {
            if (commitGeneration != generation.get()) {
                return;
            }
            final CommitOutcome outcome;
            if (exception == null) {
                outcome = new CommitOutcome(
                        true,
                        true,
                        partitions,
                        System.nanoTime() - startedAtNanos,
                        null,
                        commitGeneration);
            } else {
                outcome = new CommitOutcome(
                        true,
                        false,
                        partitions,
                        System.nanoTime() - startedAtNanos,
                        exception.getMessage(),
                        commitGeneration);
            }
            callback.accept(outcome);
        };

        try {
            consumer.commitAsync(offsets, commitCallback);
            return new CommitOutcome(true, true, partitions, System.nanoTime() - startedAtNanos, null, commitGeneration);
        } catch (RuntimeException exception) {
            final CommitOutcome outcome = new CommitOutcome(
                    true,
                    false,
                    partitions,
                    System.nanoTime() - startedAtNanos,
                    exception.getMessage(),
                    commitGeneration);
            callback.accept(outcome);
            return outcome;
        }
    }

    /**
     * Returns the current commit generation.
     *
     * @return latest generation value
     */
    public long currentGeneration() {
        return generation.get();
    }

    private static CommitOutcome skippedOutcome(final boolean async, final Set<TopicPartition> partitions) {
        return new CommitOutcome(async, true, partitions, 0L, null, 0L);
    }
}
