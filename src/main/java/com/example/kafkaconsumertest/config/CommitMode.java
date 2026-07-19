package com.example.kafkaconsumertest.config;

/**
 * Offset commit strategy for consumer workers.
 */
public enum CommitMode {
    AUTO,
    NONE,
    SYNC_RECORD,
    ASYNC_RECORD,
    SYNC_BATCH,
    ASYNC_BATCH,
    SYNC_INTERVAL,
    ASYNC_INTERVAL
}
