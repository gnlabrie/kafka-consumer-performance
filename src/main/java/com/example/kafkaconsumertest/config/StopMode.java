package com.example.kafkaconsumertest.config;

/**
 * Condition that terminates a consumer test run.
 */
public enum StopMode {
    DURATION,
    RECORD_COUNT,
    IDLE_TIMEOUT,
    END_OFFSET,
    CONTINUOUS
}
