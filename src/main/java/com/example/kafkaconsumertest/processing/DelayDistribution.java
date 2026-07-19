package com.example.kafkaconsumertest.processing;

/**
 * Statistical distribution used for variable processing delays.
 */
public enum DelayDistribution {
    /** Uniform distribution between configured minimum and maximum bounds. */
    UNIFORM,
    /** Normal distribution clamped to configured bounds. */
    NORMAL,
    /** Exponential distribution clamped to configured bounds. */
    EXPONENTIAL
}
