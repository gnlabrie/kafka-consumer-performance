package com.example.kafkaconsumertest.offset;

/**
 * Configured offset commit strategy for a consumer worker.
 */
public enum CommitStrategy {
    /** Kafka {@code enable.auto.commit=true}; no explicit commits from the tool. */
    AUTO,
    /** No commits; offsets are not persisted by this tool. */
    NONE,
    /** Synchronous commit after each successfully processed record. */
    SYNC_RECORD,
    /** Asynchronous commit after each successfully processed record. */
    ASYNC_RECORD,
    /** Synchronous commit after each successfully processed poll batch. */
    SYNC_BATCH,
    /** Asynchronous commit after each successfully processed poll batch. */
    ASYNC_BATCH,
    /** Synchronous commit on a configured time interval. */
    SYNC_INTERVAL,
    /** Asynchronous commit on a configured time interval. */
    ASYNC_INTERVAL
}
