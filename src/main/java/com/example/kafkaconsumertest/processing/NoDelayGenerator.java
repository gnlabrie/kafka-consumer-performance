package com.example.kafkaconsumertest.processing;

import java.time.Duration;

/**
 * Delay generator that always returns zero delay.
 */
public final class NoDelayGenerator implements DelayGenerator {

    /** Shared instance for no-delay processing. */
    public static final NoDelayGenerator INSTANCE = new NoDelayGenerator();

    private NoDelayGenerator() {
    }

    @Override
    public Duration nextDelay() {
        return Duration.ZERO;
    }
}
