package com.example.kafkaconsumertest.execution;

/**
 * Identifies a consumer worker within a run.
 *
 * @param value zero-based worker index
 */
public record WorkerId(int value) {
}
