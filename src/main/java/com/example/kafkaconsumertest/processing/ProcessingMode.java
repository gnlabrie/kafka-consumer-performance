package com.example.kafkaconsumertest.processing;

/**
 * Processing delay mode for simulated record handling.
 */
public enum ProcessingMode {
    /** No artificial processing delay. */
    NONE,
    /** Fixed delay for every processing invocation. */
    FIXED,
    /** Variable delay drawn from a configured distribution. */
    VARIABLE
}
