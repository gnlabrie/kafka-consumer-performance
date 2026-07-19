package com.example.kafkaconsumertest.processing;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Interruptible sleep utility for simulated processing delays.
 */
public class InterruptibleSleeper {

    /**
     * Sleeps for the requested duration, checking the thread interrupt flag in a loop.
     *
     * @param delay non-null sleep duration
     * @throws InterruptedException when the current thread is interrupted
     */
    public void sleep(final Duration delay) throws InterruptedException {
        if (delay == null) {
            throw new NullPointerException("delay must not be null");
        }
        if (delay.isZero() || delay.isNegative()) {
            return;
        }

        long remainingNanos = delay.toNanos();
        final long deadline = System.nanoTime() + remainingNanos;
        while (remainingNanos > 0L) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            final long sleepMillis = TimeUnit.NANOSECONDS.toMillis(remainingNanos);
            final int sleepNanos = (int) (remainingNanos - TimeUnit.MILLISECONDS.toNanos(sleepMillis));
            if (sleepMillis > 0L || sleepNanos > 0) {
                Thread.sleep(sleepMillis, sleepNanos);
            }
            remainingNanos = deadline - System.nanoTime();
        }
    }
}
