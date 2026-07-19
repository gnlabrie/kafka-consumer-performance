package com.example.kafkaconsumertest.processing;

import java.time.Duration;
import java.util.Random;

/**
 * Delay generator that draws uniformly from {@code [min, max]} inclusive.
 */
public final class UniformDelayGenerator implements DelayGenerator {

    private final Duration min;
    private final Duration max;
    private final Random random;

    /**
     * Creates a uniform delay generator without a seed.
     *
     * @param min minimum inclusive delay
     * @param max maximum inclusive delay
     */
    public UniformDelayGenerator(final Duration min, final Duration max) {
        this(min, max, null);
    }

    /**
     * Creates a uniform delay generator with an optional seed.
     *
     * @param min minimum inclusive delay
     * @param max maximum inclusive delay
     * @param seed optional seed for deterministic generation
     */
    public UniformDelayGenerator(final Duration min, final Duration max, final Long seed) {
        DelayBounds.validateMinMax(min, max);
        this.min = min;
        this.max = max;
        this.random = DelayBounds.createRandom(seed);
    }

    @Override
    public Duration nextDelay() {
        final long minNanos = min.toNanos();
        final long maxNanos = max.toNanos();
        if (minNanos == maxNanos) {
            return min;
        }
        final long nanos = random.nextLong(minNanos, maxNanos + 1L);
        return Duration.ofNanos(nanos);
    }
}
