package com.example.kafkaconsumertest.offset;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class CommitCoordinatorTest {

    @Test
    void recordStrategiesCommitAfterEachRecord() {
        assertThat(new CommitCoordinator(CommitStrategy.SYNC_RECORD, Duration.ofSeconds(1)).afterRecord())
                .isEqualTo(CommitDecision.SYNC);
        assertThat(new CommitCoordinator(CommitStrategy.ASYNC_RECORD, Duration.ofSeconds(1)).afterRecord())
                .isEqualTo(CommitDecision.ASYNC);
    }

    @Test
    void batchStrategiesCommitAfterEachBatch() {
        assertThat(new CommitCoordinator(CommitStrategy.SYNC_BATCH, Duration.ofSeconds(1)).afterBatch())
                .isEqualTo(CommitDecision.SYNC);
        assertThat(new CommitCoordinator(CommitStrategy.ASYNC_BATCH, Duration.ofSeconds(1)).afterBatch())
                .isEqualTo(CommitDecision.ASYNC);
    }

    @Test
    void autoAndNoneNeverCommitExplicitly() {
        CommitCoordinator autoCoordinator = new CommitCoordinator(CommitStrategy.AUTO, Duration.ofSeconds(1));
        CommitCoordinator noneCoordinator = new CommitCoordinator(CommitStrategy.NONE, Duration.ofSeconds(1));

        assertThat(autoCoordinator.afterRecord()).isEqualTo(CommitDecision.SKIP);
        assertThat(autoCoordinator.afterBatch()).isEqualTo(CommitDecision.SKIP);
        assertThat(autoCoordinator.onInterval()).isEqualTo(CommitDecision.SKIP);
        assertThat(autoCoordinator.shouldFinalCommit()).isFalse();

        assertThat(noneCoordinator.afterRecord()).isEqualTo(CommitDecision.SKIP);
        assertThat(noneCoordinator.afterBatch()).isEqualTo(CommitDecision.SKIP);
        assertThat(noneCoordinator.onInterval()).isEqualTo(CommitDecision.SKIP);
        assertThat(noneCoordinator.shouldFinalCommit()).isFalse();
    }

    @Test
    void intervalStrategiesCommitWhenElapsed() throws InterruptedException {
        CommitCoordinator syncInterval =
                new CommitCoordinator(CommitStrategy.SYNC_INTERVAL, Duration.ofMillis(20));
        CommitCoordinator asyncInterval =
                new CommitCoordinator(CommitStrategy.ASYNC_INTERVAL, Duration.ofMillis(20));

        assertThat(syncInterval.onInterval()).isEqualTo(CommitDecision.SKIP);
        assertThat(asyncInterval.onInterval()).isEqualTo(CommitDecision.SKIP);

        Thread.sleep(25);

        assertThat(syncInterval.onInterval()).isEqualTo(CommitDecision.SYNC);
        assertThat(asyncInterval.onInterval()).isEqualTo(CommitDecision.ASYNC);

        syncInterval.markCommitted();
        assertThat(syncInterval.onInterval()).isEqualTo(CommitDecision.SKIP);
    }

    @Test
    void explicitStrategiesRequireFinalCommit() {
        assertThat(new CommitCoordinator(CommitStrategy.SYNC_RECORD, Duration.ZERO).shouldFinalCommit())
                .isTrue();
        assertThat(new CommitCoordinator(CommitStrategy.ASYNC_BATCH, Duration.ZERO).shouldFinalCommit())
                .isTrue();
        assertThat(new CommitCoordinator(CommitStrategy.SYNC_INTERVAL, Duration.ZERO).shouldFinalCommit())
                .isTrue();
    }
}
