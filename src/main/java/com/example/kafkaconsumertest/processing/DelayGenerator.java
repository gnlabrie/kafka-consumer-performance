package com.example.kafkaconsumertest.processing;

import java.time.Duration;

/**
 * Generates configured processing delays after records are received.
 */
public interface DelayGenerator {

    /**
     * Returns the next configured processing delay.
     *
     * @return non-null delay duration
     */
    Duration nextDelay();

    /**
     * Returns the next configured processing delay in nanoseconds.
     *
     * @return delay duration in nanoseconds
     */
    default long nextDelayNanos() {
        return nextDelay().toNanos();
    }
}
