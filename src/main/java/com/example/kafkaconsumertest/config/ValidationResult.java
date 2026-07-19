package com.example.kafkaconsumertest.config;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * Outcome of configuration validation.
 *
 * @param errors validation errors that block execution
 * @param warnings non-blocking validation findings
 * @param estimatedMaxBatchProcessing estimated worst-case batch processing duration
 */
public record ValidationResult(
        List<String> errors,
        List<String> warnings,
        Optional<Duration> estimatedMaxBatchProcessing) {

    /**
     * Returns whether validation succeeded without errors.
     *
     * @return {@code true} when no errors are present
     */
    public boolean isValid() {
        return errors.isEmpty();
    }
}
