package com.example.kafkaconsumertest.processing;

import java.time.Duration;
import java.util.Random;

/**
 * Delay generator that draws from an exponential distribution and clamps to configured bounds.
 */
public final class ExponentialDelayGenerator implements DelayGenerator {

    private final Duration min;
    private final Duration max;
    private final double meanNanos;
    private final Random random;

    /**
     * Creates an exponential delay generator without a seed.
     *
     * @param min minimum inclusive delay
     * @param max maximum inclusive delay
     * @param mean distribution mean
     */
    public ExponentialDelayGenerator(final Duration min, final Duration max, final Duration mean) {
        this(min, max, mean, null);
    }

    /**
     * Creates an exponential delay generator with an optional seed.
     *
     * @param min minimum inclusive delay
     * @param max maximum inclusive delay
     * @param mean distribution mean
     * @param seed optional seed for deterministic generation
     */
    public ExponentialDelayGenerator(
            final Duration min,
            final Duration max,
            final Duration mean,
            final Long seed) {
        DelayBounds.validateMinMax(min, max);
        DelayBounds.requireNonNull(mean, "mean");
        if (mean.isZero() || mean.isNegative()) {
            throw new IllegalArgumentException("mean must be positive");
        }
        this.min = min;
        this.max = max;
        this.meanNanos = mean.toNanos();
        this.random = DelayBounds.createRandom(seed);
    }

    @Override
    public Duration nextDelay() {
        final double uniform = random.nextDouble();
        final double sample = uniform >= 1.0d ? meanNanos : -meanNanos * Math.log1p(-uniform);
        final long clampedNanos = DelayBounds.clampNanos(
                Math.round(sample),
                min.toNanos(),
                max.toNanos());
        return Duration.ofNanos(clampedNanos);
    }
}
