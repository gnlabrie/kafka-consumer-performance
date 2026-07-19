package com.example.kafkaconsumertest.execution;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.config.StopMode;
import com.example.kafkaconsumertest.offset.ProcessedOffsetTracker;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class RunControllerTest {

    @Test
    void reserveRecordsGrantsUpToRemainingCount() {
        final KafkaConsumerTestProperties.StopProperties stop = stopProperties(StopMode.RECORD_COUNT, 3L);
        final RunController controller = new RunController(stop);

        assertThat(controller.reserveRecords(2)).isEqualTo(2);
        assertThat(controller.reserveRecords(2)).isEqualTo(1);
        assertThat(controller.isStopRequested()).isTrue();
        assertThat(controller.reserveRecords(1)).isZero();
    }

    @Test
    void durationModeRequestsStopWhenDeadlinePasses() throws InterruptedException {
        final KafkaConsumerTestProperties.StopProperties stop = stopProperties(StopMode.DURATION, null);
        stop.setDuration(Duration.ofMillis(30));
        final RunController controller = new RunController(stop);

        assertThat(controller.isDurationExpired()).isFalse();
        Thread.sleep(40);
        controller.evaluateStopConditions();

        assertThat(controller.isStopRequested()).isTrue();
        assertThat(controller.stopReason()).isEqualTo("duration elapsed");
    }

    @Test
    void continuousModeDoesNotStopViaDurationOrIdleChecks() throws InterruptedException {
        final KafkaConsumerTestProperties.StopProperties stop = stopProperties(StopMode.CONTINUOUS, null);
        stop.setDuration(Duration.ofMillis(1));
        stop.setIdleTimeout(Duration.ofMillis(1));
        final RunController controller = new RunController(stop);

        Thread.sleep(20);
        controller.evaluateStopConditions();

        assertThat(controller.isStopRequested()).isFalse();
        assertThat(controller.isDurationExpired()).isFalse();
        assertThat(controller.isIdleTimeoutExpired()).isFalse();
    }

    @Test
    void endOffsetModeCompletesWhenProcessedOffsetsReachSnapshot() {
        final KafkaConsumerTestProperties.StopProperties stop = stopProperties(StopMode.END_OFFSET, null);
        final RunController controller = new RunController(stop);
        final TopicPartition partition = new TopicPartition("topic-a", 0);
        controller.registerEndOffsets(Map.of(partition, 5L));

        final ProcessedOffsetTracker tracker = new ProcessedOffsetTracker();
        tracker.markProcessed(partition, 3L);
        assertThat(controller.isEndReached(List.of(partition), tracker)).isFalse();

        tracker.markProcessed(partition, 4L);
        assertThat(controller.isEndReached(List.of(partition), tracker)).isTrue();
    }

    @Test
    void endOffsetSnapshotDoesNotExtendForLaterMessages() {
        final KafkaConsumerTestProperties.StopProperties stop = stopProperties(StopMode.END_OFFSET, null);
        final RunController controller = new RunController(stop);
        final TopicPartition partition = new TopicPartition("topic-a", 1);
        controller.registerEndOffsets(Map.of(partition, 2L));
        controller.registerEndOffsets(Map.of(partition, 99L));

        final ProcessedOffsetTracker tracker = new ProcessedOffsetTracker();
        tracker.markProcessed(partition, 1L);
        assertThat(controller.isEndReached(List.of(partition), tracker)).isTrue();
    }

    @Test
    void idleTimeoutUsesLatestRecordReceiveTime() throws InterruptedException {
        final KafkaConsumerTestProperties.StopProperties stop = stopProperties(StopMode.IDLE_TIMEOUT, null);
        stop.setIdleTimeout(Duration.ofMillis(200));
        final RunController controller = new RunController(stop);

        controller.noteRecordReceived();
        Thread.sleep(50);
        controller.evaluateStopConditions();
        assertThat(controller.isStopRequested()).isFalse();

        Thread.sleep(180);
        controller.evaluateStopConditions();
        assertThat(controller.isStopRequested()).isTrue();
        assertThat(controller.stopReason()).isEqualTo("idle timeout elapsed");
    }

    private static KafkaConsumerTestProperties.StopProperties stopProperties(
            final StopMode mode,
            final Long recordCount) {
        final KafkaConsumerTestProperties.StopProperties stop = new KafkaConsumerTestProperties.StopProperties();
        stop.setMode(mode);
        stop.setRecordCount(recordCount);
        stop.setDuration(Duration.ofSeconds(60));
        stop.setIdleTimeout(Duration.ofSeconds(5));
        stop.setDrainCurrentBatch(true);
        return stop;
    }
}
