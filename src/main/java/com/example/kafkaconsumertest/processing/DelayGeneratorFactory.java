package com.example.kafkaconsumertest.processing;

import java.time.Duration;
import java.util.Objects;

/**
 * Creates {@link DelayGenerator} instances from {@link ProcessingDelayConfig}.
 */
public final class DelayGeneratorFactory {

    /**
     * Creates a delay generator for the supplied configuration.
     *
     * @param config processing delay configuration
     * @return configured delay generator
     */
    public DelayGenerator create(final ProcessingDelayConfig config) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(config.mode(), "mode must not be null");

        return switch (config.mode()) {
            case NONE -> NoDelayGenerator.INSTANCE;
            case FIXED -> createFixed(config.fixedDelay());
            case VARIABLE -> createVariable(config);
        };
    }

    private DelayGenerator createFixed(final Duration fixedDelay) {
        DelayBounds.requireNonNull(fixedDelay, "fixedDelay");
        return new FixedDelayGenerator(fixedDelay);
    }

    private DelayGenerator createVariable(final ProcessingDelayConfig config) {
        final DelayDistribution distribution = Objects.requireNonNull(
                config.distribution(),
                "distribution must not be null for VARIABLE mode");
        final Duration min = Objects.requireNonNull(config.min(), "min must not be null for VARIABLE mode");
        final Duration max = Objects.requireNonNull(config.max(), "max must not be null for VARIABLE mode");
        DelayBounds.validateMinMax(min, max);

        return switch (distribution) {
            case UNIFORM -> new UniformDelayGenerator(min, max, config.seed());
            case NORMAL -> createNormal(min, max, config.mean(), config.stdDev(), config.seed());
            case EXPONENTIAL -> createExponential(min, max, config.mean(), config.seed());
        };
    }

    private DelayGenerator createNormal(
            final Duration min,
            final Duration max,
            final Duration mean,
            final Duration stdDev,
            final Long seed) {
        DelayBounds.requireNonNull(mean, "mean must not be null for NORMAL distribution");
        DelayBounds.requireNonNull(stdDev, "stdDev must not be null for NORMAL distribution");
        return new NormalDelayGenerator(min, max, mean, stdDev, seed);
    }

    private DelayGenerator createExponential(
            final Duration min,
            final Duration max,
            final Duration mean,
            final Long seed) {
        DelayBounds.requireNonNull(mean, "mean must not be null for EXPONENTIAL distribution");
        return new ExponentialDelayGenerator(min, max, mean, seed);
    }
}
