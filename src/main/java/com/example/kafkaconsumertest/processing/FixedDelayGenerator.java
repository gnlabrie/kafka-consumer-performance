package com.example.kafkaconsumertest.processing;

import java.time.Duration;
import java.util.Objects;

/**
 * Delay generator that always returns a fixed delay.
 */
public final class FixedDelayGenerator implements DelayGenerator {

    private final Duration delay;

    /**
     * Creates a fixed delay generator.
     *
     * @param delay non-null fixed delay
     */
    public FixedDelayGenerator(final Duration delay) {
        this.delay = Objects.requireNonNull(delay, "delay must not be null");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("delay must not be negative");
        }
    }

    @Override
    public Duration nextDelay() {
        return delay;
    }
}
