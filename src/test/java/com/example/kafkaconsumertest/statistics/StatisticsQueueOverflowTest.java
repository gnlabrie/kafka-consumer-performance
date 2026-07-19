package com.example.kafkaconsumertest.statistics;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class StatisticsQueueOverflowTest {

    @Test
    void overflowIncrementsDropsMarksIncompleteAndRequestsShutdown() {
        final DroppedStatistics droppedStatistics = new DroppedStatistics();
        final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        final StatisticsQueues queues = new StatisticsQueues(
                1,
                droppedStatistics,
                ignored -> shutdownRequested.set(true));

        final RecordStat first = sampleRecordStat(0L);
        final RecordStat second = sampleRecordStat(1L);

        assertThat(queues.offerRecord(first)).isTrue();
        assertThat(queues.offerRecord(second)).isFalse();

        assertThat(droppedStatistics.getRecordDrops()).isEqualTo(1);
        assertThat(droppedStatistics.getPollDrops()).isZero();
        assertThat(droppedStatistics.getCommitDrops()).isZero();
        assertThat(droppedStatistics.getRebalanceDrops()).isZero();
        assertThat(droppedStatistics.getTotalDrops()).isEqualTo(1);
        assertThat(droppedStatistics.isIncomplete()).isTrue();
        assertThat(shutdownRequested).isTrue();
    }

    @Test
    void overflowWithoutShutdownHandlerStillMarksIncomplete() {
        final DroppedStatistics droppedStatistics = new DroppedStatistics();
        final StatisticsQueues queues = new StatisticsQueues(1, droppedStatistics, null);

        assertThat(queues.offerPoll(samplePollStat())).isTrue();
        assertThat(queues.offerPoll(samplePollStat())).isFalse();

        assertThat(droppedStatistics.getPollDrops()).isEqualTo(1);
        assertThat(droppedStatistics.isIncomplete()).isTrue();
    }

    private static RecordStat sampleRecordStat(final long offset) {
        final Instant now = Instant.parse("2026-07-18T12:00:00Z");
        return new RecordStat(
                1,
                "client-1",
                "group-a",
                "topic-a",
                0,
                offset,
                now,
                now,
                now,
                now,
                now,
                10L,
                11L,
                4,
                8,
                true,
                "",
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    private static PollStat samplePollStat() {
        final Instant now = Instant.parse("2026-07-18T12:00:00Z");
        return new PollStat(1, "client-1", now, now, 5L, 0, true);
    }
}
