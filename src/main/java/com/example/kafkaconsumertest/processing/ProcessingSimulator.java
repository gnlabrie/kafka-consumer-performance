package com.example.kafkaconsumertest.processing;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Applies configured processing delays after records are received.
 */
public final class ProcessingSimulator {

    private final ProcessingScope scope;

    /**
     * Creates a processing simulator for the configured scope.
     *
     * @param scope delay application scope
     */
    public ProcessingSimulator(final ProcessingScope scope) {
        this.scope = Objects.requireNonNull(scope, "scope must not be null");
    }

    /**
     * Returns the configured processing scope.
     *
     * @return processing scope
     */
    public ProcessingScope scope() {
        return scope;
    }

    /**
     * Simulates processing for a single record.
     *
     * @param delayGenerator delay generator for this worker
     * @param sleeper interruptible sleeper used to wait for the configured delay
     * @return processing result with configured and measured durations
     */
    public ProcessingResult processRecord(
            final DelayGenerator delayGenerator,
            final InterruptibleSleeper sleeper) {
        return applyDelay(delayGenerator, sleeper);
    }

    /**
     * Simulates processing for an entire polled batch.
     *
     * @param delayGenerator delay generator for this worker
     * @param sleeper interruptible sleeper used to wait for the configured delay
     * @return processing result with configured and measured durations
     */
    public ProcessingResult processBatch(
            final DelayGenerator delayGenerator,
            final InterruptibleSleeper sleeper) {
        return applyDelay(delayGenerator, sleeper);
    }

    private ProcessingResult applyDelay(
            final DelayGenerator delayGenerator,
            final InterruptibleSleeper sleeper) {
        Objects.requireNonNull(delayGenerator, "delayGenerator must not be null");
        Objects.requireNonNull(sleeper, "sleeper must not be null");

        final Duration configuredDelay = delayGenerator.nextDelay();
        final long startNanos = System.nanoTime();
        try {
            sleeper.sleep(configuredDelay);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            return new ProcessingResult(
                    configuredDelay,
                    Duration.ofNanos(System.nanoTime() - startNanos),
                    false,
                    Optional.of("interrupted"));
        }
        return new ProcessingResult(
                configuredDelay,
                Duration.ofNanos(System.nanoTime() - startNanos),
                true,
                Optional.empty());
    }
}
