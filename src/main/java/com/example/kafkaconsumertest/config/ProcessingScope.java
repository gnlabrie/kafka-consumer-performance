package com.example.kafkaconsumertest.config;

/**
 * Whether processing delay is applied per record or once per poll batch.
 */
public enum ProcessingScope {
    PER_RECORD,
    PER_BATCH
}
