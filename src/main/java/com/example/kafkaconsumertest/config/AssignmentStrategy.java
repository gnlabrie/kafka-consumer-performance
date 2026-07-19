package com.example.kafkaconsumertest.config;

/**
 * Consumer group partition assignment strategy.
 */
public enum AssignmentStrategy {
    RANGE,
    ROUND_ROBIN,
    STICKY,
    COOPERATIVE_STICKY
}
