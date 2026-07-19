package com.example.kafkaconsumertest.offset;

import java.time.Duration;
import java.util.Objects;

/**
 * Decides when a worker should commit processed offsets based on {@link CommitStrategy}.
 *
 * <p>Commit timing only is decided here; callers must supply offsets from
 * {@link ProcessedOffsetTracker#offsetsToCommit()} so unprocessed records are never committed.
 */
public final class CommitCoordinator {

    private final CommitStrategy strategy;
    private final Duration commitInterval;
    private long lastCommitNanos;

    /**
     * Creates a coordinator for the given strategy.
     *
     * @param strategy       configured commit strategy
     * @param commitInterval interval for {@code *_INTERVAL} strategies; ignored otherwise
     */
    public CommitCoordinator(final CommitStrategy strategy, final Duration commitInterval) {
        this.strategy = Objects.requireNonNull(strategy, "strategy");
        this.commitInterval = Objects.requireNonNull(commitInterval, "commitInterval");
        this.lastCommitNanos = System.nanoTime();
    }

    /**
     * Evaluates whether to commit after a single record has been processed.
     *
     * @return commit decision for record-level strategies
     */
    public CommitDecision afterRecord() {
        return switch (strategy) {
            case SYNC_RECORD -> CommitDecision.SYNC;
            case ASYNC_RECORD -> CommitDecision.ASYNC;
            case AUTO, NONE, SYNC_BATCH, ASYNC_BATCH, SYNC_INTERVAL, ASYNC_INTERVAL -> CommitDecision.SKIP;
        };
    }

    /**
     * Evaluates whether to commit after an entire poll batch has been processed.
     *
     * @return commit decision for batch-level strategies
     */
    public CommitDecision afterBatch() {
        return switch (strategy) {
            case SYNC_BATCH -> CommitDecision.SYNC;
            case ASYNC_BATCH -> CommitDecision.ASYNC;
            case AUTO, NONE, SYNC_RECORD, ASYNC_RECORD, SYNC_INTERVAL, ASYNC_INTERVAL -> CommitDecision.SKIP;
        };
    }

    /**
     * Evaluates whether the configured commit interval has elapsed.
     *
     * @return commit decision for interval strategies when the interval has passed
     */
    public CommitDecision onInterval() {
        if (strategy != CommitStrategy.SYNC_INTERVAL && strategy != CommitStrategy.ASYNC_INTERVAL) {
            return CommitDecision.SKIP;
        }
        if (System.nanoTime() - lastCommitNanos < commitInterval.toNanos()) {
            return CommitDecision.SKIP;
        }
        return strategy == CommitStrategy.SYNC_INTERVAL ? CommitDecision.SYNC : CommitDecision.ASYNC;
    }

    /**
     * Indicates whether a final synchronous commit should run during worker shutdown.
     *
     * @return {@code true} for explicit commit strategies
     */
    public boolean shouldFinalCommit() {
        return switch (strategy) {
            case SYNC_RECORD, SYNC_BATCH, SYNC_INTERVAL,
                 ASYNC_RECORD, ASYNC_BATCH, ASYNC_INTERVAL -> true;
            case AUTO, NONE -> false;
        };
    }

    /**
     * Resets the interval timer after a successful commit.
     */
    public void markCommitted() {
        lastCommitNanos = System.nanoTime();
    }

    /**
     * Returns the commit interval configured for this coordinator.
     *
     * @return commit interval
     */
    public Duration commitInterval() {
        return commitInterval;
    }

    /**
     * Returns the configured commit strategy.
     *
     * @return commit strategy
     */
    public CommitStrategy strategy() {
        return strategy;
    }
}
