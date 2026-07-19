package com.example.kafkaconsumertest.statistics;

/**
 * Receives runtime statistics from consumer workers without blocking poll loops.
 */
public interface StatisticsSink {

    /**
     * Offers a per-record statistic for asynchronous persistence.
     *
     * @param stat record statistic
     */
    void offerRecord(RecordStat stat);

    /**
     * Offers a poll-cycle statistic for asynchronous persistence.
     *
     * @param stat poll statistic
     */
    void offerPoll(PollStat stat);

    /**
     * Offers an offset commit statistic for asynchronous persistence.
     *
     * @param stat commit statistic
     */
    void offerCommit(CommitStat stat);

    /**
     * Offers a rebalance statistic for asynchronous persistence.
     *
     * @param stat rebalance statistic
     */
    void offerRebalance(RebalanceStat stat);

    /**
     * Requests run shutdown, for example after a statistics queue overflow.
     *
     * @param reason shutdown reason
     */
    void requestShutdown(String reason);
}
