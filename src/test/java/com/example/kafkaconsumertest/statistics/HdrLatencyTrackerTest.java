package com.example.kafkaconsumertest.statistics;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class HdrLatencyTrackerTest {

    @Test
    void recordsPercentilesAndMax() {
        final HdrLatencyTracker tracker = new HdrLatencyTracker();

        for (long value = 1; value <= 100; value++) {
            tracker.recordProcessingDurationMs(value);
        }

        assertThat(tracker.getSampleCount()).isEqualTo(100);
        assertThat(tracker.getP50Ms()).isBetween(45L, 55L);
        assertThat(tracker.getP95Ms()).isBetween(90L, 99L);
        assertThat(tracker.getP99Ms()).isBetween(97L, 100L);
        assertThat(tracker.getMaxMs()).isEqualTo(100L);

        final HdrLatencyTracker.Snapshot snapshot = tracker.snapshot();
        assertThat(snapshot.sampleCount()).isEqualTo(100);
        assertThat(snapshot.maxMs()).isEqualTo(100L);
    }

    @Test
    void ignoresNegativeDurations() {
        final HdrLatencyTracker tracker = new HdrLatencyTracker();

        tracker.recordProcessingDurationMs(-1L);
        tracker.recordProcessingDurationMs(10L);

        assertThat(tracker.getSampleCount()).isEqualTo(1);
        assertThat(tracker.getMaxMs()).isEqualTo(10L);
    }
}
