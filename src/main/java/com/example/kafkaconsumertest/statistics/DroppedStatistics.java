package com.example.kafkaconsumertest.statistics;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks dropped statistics rows and whether the run should be marked incomplete.
 */
public final class DroppedStatistics {

    private final AtomicLong recordDrops = new AtomicLong();
    private final AtomicLong pollDrops = new AtomicLong();
    private final AtomicLong commitDrops = new AtomicLong();
    private final AtomicLong rebalanceDrops = new AtomicLong();
    private final AtomicBoolean incomplete = new AtomicBoolean(false);

    /**
     * Records a dropped record-statistics row.
     */
    public void incrementRecordDrops() {
        recordDrops.incrementAndGet();
    }

    /**
     * Records a dropped poll-statistics row.
     */
    public void incrementPollDrops() {
        pollDrops.incrementAndGet();
    }

    /**
     * Records a dropped commit-statistics row.
     */
    public void incrementCommitDrops() {
        commitDrops.incrementAndGet();
    }

    /**
     * Records a dropped rebalance-statistics row.
     */
    public void incrementRebalanceDrops() {
        rebalanceDrops.incrementAndGet();
    }

    /**
     * Marks the run as incomplete due to dropped statistics.
     */
    public void markIncomplete() {
        incomplete.set(true);
    }

    /**
     * @return number of dropped record rows
     */
    public long getRecordDrops() {
        return recordDrops.get();
    }

    /**
     * @return number of dropped poll rows
     */
    public long getPollDrops() {
        return pollDrops.get();
    }

    /**
     * @return number of dropped commit rows
     */
    public long getCommitDrops() {
        return commitDrops.get();
    }

    /**
     * @return number of dropped rebalance rows
     */
    public long getRebalanceDrops() {
        return rebalanceDrops.get();
    }

    /**
     * @return total number of dropped rows across all queues
     */
    public long getTotalDrops() {
        return recordDrops.get() + pollDrops.get() + commitDrops.get() + rebalanceDrops.get();
    }

    /**
     * @return {@code true} when any statistics were dropped
     */
    public boolean isIncomplete() {
        return incomplete.get();
    }

    /**
     * Immutable snapshot of dropped-statistics counters.
     *
     * @param recordDrops     dropped record rows
     * @param pollDrops       dropped poll rows
     * @param commitDrops     dropped commit rows
     * @param rebalanceDrops  dropped rebalance rows
     * @param incomplete      whether the run is incomplete
     */
    public record Snapshot(
            long recordDrops,
            long pollDrops,
            long commitDrops,
            long rebalanceDrops,
            boolean incomplete) {
    }

    /**
     * Captures the current dropped-statistics state.
     *
     * @return immutable snapshot
     */
    public Snapshot snapshot() {
        return new Snapshot(
                recordDrops.get(),
                pollDrops.get(),
                commitDrops.get(),
                rebalanceDrops.get(),
                incomplete.get());
    }
}
