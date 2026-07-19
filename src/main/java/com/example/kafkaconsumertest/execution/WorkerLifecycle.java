package com.example.kafkaconsumertest.execution;

/**
 * Lifecycle state for a consumer worker thread.
 */
public enum WorkerLifecycle {
    CREATED,
    STARTING,
    RUNNING,
    STOPPING,
    STOPPED,
    FAILED
}
