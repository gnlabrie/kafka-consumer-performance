package com.example.kafkaconsumertest.processing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;

import org.junit.jupiter.api.Test;

class InterruptibleSleeperTest {

    @Test
    void sleepRejectsNullDelay() {
        assertThatThrownBy(() -> new InterruptibleSleeper().sleep(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("delay must not be null");
    }

    @Test
    void sleepReturnsImmediatelyForZeroOrNegativeDelay() throws Exception {
        final InterruptibleSleeper sleeper = new InterruptibleSleeper();
        final long startNanos = System.nanoTime();

        sleeper.sleep(Duration.ZERO);
        sleeper.sleep(Duration.ofMillis(-1));

        assertThat(System.nanoTime() - startNanos).isLessThan(Duration.ofMillis(50).toNanos());
    }

    @Test
    void interruptStopsSleepEarly() throws Exception {
        final InterruptibleSleeper sleeper = new InterruptibleSleeper();
        final Thread sleeperThread = new Thread(() -> {
            try {
                sleeper.sleep(Duration.ofSeconds(30));
            } catch (InterruptedException exception) {
                // expected
            }
        }, "interruptible-sleeper-thread");
        final long startNanos = System.nanoTime();
        sleeperThread.start();

        sleeperThread.interrupt();
        sleeperThread.join(Duration.ofSeconds(2).toMillis());

        assertThat(sleeperThread.isAlive()).isFalse();
        assertThat(System.nanoTime() - startNanos).isLessThan(Duration.ofSeconds(2).toNanos());
    }
}
