package com.example.kafkaconsumertest.util;

/**
 * Producer header names optionally captured during consumer testing.
 */
public final class ProducerHeaderNames {

    public static final String CREATED_AT = "kpt-created-at";
    public static final String CREATED_AT_EPOCH_MS = "kpt-created-at-epoch-ms";
    public static final String SEQUENCE_NUMBER = "kpt-sequence-number";
    public static final String RUN_ID = "kpt-run-id";

    private ProducerHeaderNames() {
    }
}
