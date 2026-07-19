package com.example.kafkaconsumertest.statistics;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;

/**
 * Bounded queues for statistics events with overflow handling.
 */
public final class StatisticsQueues {

    private final BlockingQueue<RecordStat> recordQueue;
    private final BlockingQueue<PollStat> pollQueue;
    private final BlockingQueue<CommitStat> commitQueue;
    private final BlockingQueue<RebalanceStat> rebalanceQueue;
    private final DroppedStatistics droppedStatistics;
    private final Consumer<DroppedStatistics> overflowHandler;

    /**
     * Creates bounded statistics queues.
     *
     * @param capacity           maximum queue size per event type
     * @param droppedStatistics  drop counter holder
     * @param overflowHandler    invoked after a drop when overflow handling is required
     */
    public StatisticsQueues(
            final int capacity,
            final DroppedStatistics droppedStatistics,
            final Consumer<DroppedStatistics> overflowHandler) {
        this.recordQueue = new ArrayBlockingQueue<>(capacity);
        this.pollQueue = new ArrayBlockingQueue<>(capacity);
        this.commitQueue = new ArrayBlockingQueue<>(capacity);
        this.rebalanceQueue = new ArrayBlockingQueue<>(capacity);
        this.droppedStatistics = droppedStatistics;
        this.overflowHandler = overflowHandler;
    }

    /**
     * @return queue for record statistics
     */
    public BlockingQueue<RecordStat> recordQueue() {
        return recordQueue;
    }

    /**
     * @return queue for poll statistics
     */
    public BlockingQueue<PollStat> pollQueue() {
        return pollQueue;
    }

    /**
     * @return queue for commit statistics
     */
    public BlockingQueue<CommitStat> commitQueue() {
        return commitQueue;
    }

    /**
     * @return queue for rebalance statistics
     */
    public BlockingQueue<RebalanceStat> rebalanceQueue() {
        return rebalanceQueue;
    }

    /**
     * Offers a record-statistics row, handling overflow when the queue is full.
     *
     * @param stat record statistics row
     * @return {@code true} when the row was enqueued
     */
    public boolean offerRecord(final RecordStat stat) {
        return offer(recordQueue, stat, droppedStatistics::incrementRecordDrops);
    }

    /**
     * Offers a poll-statistics row, handling overflow when the queue is full.
     *
     * @param stat poll statistics row
     * @return {@code true} when the row was enqueued
     */
    public boolean offerPoll(final PollStat stat) {
        return offer(pollQueue, stat, droppedStatistics::incrementPollDrops);
    }

    /**
     * Offers a commit-statistics row, handling overflow when the queue is full.
     *
     * @param stat commit statistics row
     * @return {@code true} when the row was enqueued
     */
    public boolean offerCommit(final CommitStat stat) {
        return offer(commitQueue, stat, droppedStatistics::incrementCommitDrops);
    }

    /**
     * Offers a rebalance-statistics row, handling overflow when the queue is full.
     *
     * @param stat rebalance statistics row
     * @return {@code true} when the row was enqueued
     */
    public boolean offerRebalance(final RebalanceStat stat) {
        return offer(rebalanceQueue, stat, droppedStatistics::incrementRebalanceDrops);
    }

    private <T> boolean offer(
            final BlockingQueue<T> queue,
            final T stat,
            final Runnable dropCounter) {
        if (queue.offer(stat)) {
            return true;
        }
        dropCounter.run();
        droppedStatistics.markIncomplete();
        if (overflowHandler != null) {
            overflowHandler.accept(droppedStatistics);
        }
        return false;
    }
}
