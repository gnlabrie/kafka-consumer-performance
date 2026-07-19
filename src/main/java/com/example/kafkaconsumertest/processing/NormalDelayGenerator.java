package com.example.kafkaconsumertest.processing;

import java.time.Duration;
import java.util.Random;

/**
 * Delay generator that draws from a normal distribution and clamps to configured bounds.
 */
public final class NormalDelayGenerator implements DelayGenerator {

    private final Duration min;
    private final Duration max;
    private final double meanNanos;
    private final double stdDevNanos;
    private final Random random;

    /**
     * Creates a normal delay generator without a seed.
     *
     * @param min minimum inclusive delay
     * @param max maximum inclusive delay
     * @param mean distribution mean
     * @param stdDev distribution standard deviation
     */
    public NormalDelayGenerator(
            final Duration min,
            final Duration max,
            final Duration mean,
            final Duration stdDev) {
        this(min, max, mean, stdDev, null);
    }

    /**
     * Creates a normal delay generator with an optional seed.
     *
     * @param min minimum inclusive delay
     * @param max maximum inclusive delay
     * @param mean distribution mean
     * @param stdDev distribution standard deviation
     * @param seed optional seed for deterministic generation
     */
    public NormalDelayGenerator(
            final Duration min,
            final Duration max,
            final Duration mean,
            final Duration stdDev,
            final Long seed) {
        DelayBounds.validateMinMax(min, max);
        DelayBounds.requireNonNull(mean, "mean");
        DelayBounds.requireNonNull(stdDev, "stdDev");
        if (stdDev.isNegative()) {
            throw new IllegalArgumentException("stdDev must not be negative");
        }
        this.min = min;
        this.max = max;
        this.meanNanos = mean.toNanos();
        this.stdDevNanos = stdDev.toNanos();
        this.random = DelayBounds.createRandom(seed);
    }

    @Override
    public Duration nextDelay() {
        final double sample = meanNanos + stdDevNanos * random.nextGaussian();
        final long clampedNanos = DelayBounds.clampNanos(
                Math.round(sample),
                min.toNanos(),
                max.toNanos());
        return Duration.ofNanos(clampedNanos);
    }
}
