package com.example.kafkaconsumertest.processing;

/**
 * Scope at which processing delay is applied.
 */
public enum ProcessingScope {
    /** Apply delay once per consumed record. */
    PER_RECORD,
    /** Apply delay once per polled batch. */
    PER_BATCH
}
