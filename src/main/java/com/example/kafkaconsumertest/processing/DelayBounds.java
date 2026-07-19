package com.example.kafkaconsumertest.processing;

import java.time.Duration;
import java.util.Objects;
import java.util.Random;

/**
 * Shared validation and clamping helpers for delay generators.
 */
final class DelayBounds {

    private DelayBounds() {
    }

    static void requireNonNull(Duration value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
    }

    static void validateMinMax(Duration min, Duration max) {
        requireNonNull(min, "min");
        requireNonNull(max, "max");
        if (min.compareTo(max) > 0) {
            throw new IllegalArgumentException("min must not exceed max");
        }
    }

    static long clampNanos(long value, long minNanos, long maxNanos) {
        return Math.clamp(value, minNanos, maxNanos);
    }

    static Duration clamp(Duration value, Duration min, Duration max) {
        return Duration.ofNanos(clampNanos(value.toNanos(), min.toNanos(), max.toNanos()));
    }

    static Random createRandom(Long seed) {
        if (seed == null) {
            return new Random();
        }
        return new Random(seed);
    }
}
