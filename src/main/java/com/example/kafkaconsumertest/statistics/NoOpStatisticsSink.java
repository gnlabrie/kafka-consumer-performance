package com.example.kafkaconsumertest.statistics;

import com.example.kafkaconsumertest.execution.RunController;

/**
 * Discards statistics and forwards shutdown requests to the run controller.
 */
public final class NoOpStatisticsSink implements StatisticsSink {

    private final RunController runController;

    /**
     * Creates a sink that delegates shutdown requests to the run controller.
     *
     * @param runController shared run controller
     */
    public NoOpStatisticsSink(final RunController runController) {
        this.runController = runController;
    }

    @Override
    public void offerRecord(final RecordStat stat) {
        // intentionally discarded
    }

    @Override
    public void offerPoll(final PollStat stat) {
        // intentionally discarded
    }

    @Override
    public void offerCommit(final CommitStat stat) {
        // intentionally discarded
    }

    @Override
    public void offerRebalance(final RebalanceStat stat) {
        // intentionally discarded
    }

    @Override
    public void requestShutdown(final String reason) {
        runController.requestStop(reason);
    }
}
