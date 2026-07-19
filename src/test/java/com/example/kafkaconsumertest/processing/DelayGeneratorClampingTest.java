package com.example.kafkaconsumertest.processing;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class DelayGeneratorClampingTest {

    private static final Duration MIN = Duration.ofMillis(10);
    private static final Duration MAX = Duration.ofMillis(20);

    @Test
    void uniformDelayStaysWithinBounds() {
        final DelayGenerator generator = new UniformDelayGenerator(MIN, MAX, 42L);

        for (int index = 0; index < 1_000; index++) {
            final Duration delay = generator.nextDelay();
            assertThat(delay).isBetween(MIN, MAX);
        }
    }

    @Test
    void normalDelayStaysWithinBoundsWhenMeanIsOutsideRange() {
        final DelayGenerator generator = new NormalDelayGenerator(
                MIN,
                MAX,
                Duration.ofSeconds(5),
                Duration.ofMillis(1),
                99L);

        for (int index = 0; index < 1_000; index++) {
            final Duration delay = generator.nextDelay();
            assertThat(delay).isBetween(MIN, MAX);
        }
    }

    @Test
    void exponentialDelayStaysWithinBoundsWhenMeanIsVerySmall() {
        final DelayGenerator generator = new ExponentialDelayGenerator(
                MIN,
                MAX,
                Duration.ofNanos(1),
                7L);

        for (int index = 0; index < 1_000; index++) {
            final Duration delay = generator.nextDelay();
            assertThat(delay).isBetween(MIN, MAX);
        }
    }

    @Test
    void exponentialDelayStaysWithinBoundsWhenMeanIsVeryLarge() {
        final DelayGenerator generator = new ExponentialDelayGenerator(
                MIN,
                MAX,
                Duration.ofSeconds(30),
                11L);

        for (int index = 0; index < 1_000; index++) {
            final Duration delay = generator.nextDelay();
            assertThat(delay).isBetween(MIN, MAX);
        }
    }

    @Test
    void fixedDelayGeneratorDoesNotClamp() {
        final Duration fixedDelay = Duration.ofMillis(50);
        final DelayGenerator generator = new FixedDelayGenerator(fixedDelay);

        assertThat(generator.nextDelay()).isEqualTo(fixedDelay);
    }

    @Test
    void noDelayGeneratorReturnsZero() {
        assertThat(NoDelayGenerator.INSTANCE.nextDelay()).isEqualTo(Duration.ZERO);
    }
}
