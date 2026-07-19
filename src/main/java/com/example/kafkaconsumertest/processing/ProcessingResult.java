package com.example.kafkaconsumertest.processing;

import java.time.Duration;
import java.util.Optional;

/**
 * Outcome of simulated processing for one record or one batch.
 *
 * @param configuredDelay configured delay returned by the delay generator
 * @param actualDuration measured elapsed processing time
 * @param success whether processing completed without interruption
 * @param error optional error message when processing did not succeed
 */
public record ProcessingResult(
        Duration configuredDelay,
        Duration actualDuration,
        boolean success,
        Optional<String> error) {
}
