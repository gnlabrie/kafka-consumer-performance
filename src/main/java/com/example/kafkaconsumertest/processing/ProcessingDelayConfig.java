package com.example.kafkaconsumertest.processing;

import java.time.Duration;

/**
 * Self-contained processing delay configuration used to build {@link DelayGenerator} instances.
 *
 * @param mode processing mode
 * @param fixedDelay delay for {@link ProcessingMode#FIXED}
 * @param min minimum delay bound for variable distributions
 * @param max maximum delay bound for variable distributions
 * @param mean mean delay for normal and exponential distributions
 * @param stdDev standard deviation for normal distribution
 * @param distribution variable delay distribution
 * @param seed optional seed for deterministic delay generation
 */
public record ProcessingDelayConfig(
        ProcessingMode mode,
        Duration fixedDelay,
        Duration min,
        Duration max,
        Duration mean,
        Duration stdDev,
        DelayDistribution distribution,
        Long seed) {
}
