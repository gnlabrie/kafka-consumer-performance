package com.example.kafkaconsumertest.statistics;

import org.HdrHistogram.Histogram;

/**
 * Tracks processing latency using HdrHistogram percentiles.
 */
public final class HdrLatencyTracker {

    private static final long HIGHEST_TRACKABLE_VALUE_MS = 3_600_000L;
    private static final int SIGNIFICANT_DIGITS = 3;

    private final Histogram histogram = new Histogram(HIGHEST_TRACKABLE_VALUE_MS, SIGNIFICANT_DIGITS);

    /**
     * Records a processing duration sample.
     *
     * @param durationMs measured processing duration in milliseconds
     */
    public void recordProcessingDurationMs(final long durationMs) {
        if (durationMs < 0) {
            return;
        }
        synchronized (histogram) {
            histogram.recordValue(durationMs);
        }
    }

    /**
     * @return 50th percentile processing latency in milliseconds
     */
    public long getP50Ms() {
        return percentile(50.0d);
    }

    /**
     * @return 95th percentile processing latency in milliseconds
     */
    public long getP95Ms() {
        return percentile(95.0d);
    }

    /**
     * @return 99th percentile processing latency in milliseconds
     */
    public long getP99Ms() {
        return percentile(99.0d);
    }

    /**
     * @return maximum observed processing latency in milliseconds
     */
    public long getMaxMs() {
        synchronized (histogram) {
            return histogram.getMaxValue();
        }
    }

    /**
     * @return total number of recorded processing samples
     */
    public long getSampleCount() {
        synchronized (histogram) {
            return histogram.getTotalCount();
        }
    }

    /**
     * Immutable latency percentile snapshot.
     *
     * @param sampleCount number of recorded samples
     * @param p50Ms       50th percentile in milliseconds
     * @param p95Ms       95th percentile in milliseconds
     * @param p99Ms       99th percentile in milliseconds
     * @param maxMs       maximum observed latency in milliseconds
     */
    public record Snapshot(long sampleCount, long p50Ms, long p95Ms, long p99Ms, long maxMs) {
    }

    /**
     * Captures the current latency distribution.
     *
     * @return immutable snapshot
     */
    public Snapshot snapshot() {
        synchronized (histogram) {
            return new Snapshot(
                    histogram.getTotalCount(),
                    histogram.getValueAtPercentile(50.0d),
                    histogram.getValueAtPercentile(95.0d),
                    histogram.getValueAtPercentile(99.0d),
                    histogram.getMaxValue());
        }
    }

    private long percentile(final double percentile) {
        synchronized (histogram) {
            return histogram.getValueAtPercentile(percentile);
        }
    }
}
