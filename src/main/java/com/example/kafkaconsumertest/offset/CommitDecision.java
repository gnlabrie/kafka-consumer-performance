package com.example.kafkaconsumertest.offset;

/**
 * Commit action chosen by {@link CommitCoordinator} for the current poll-loop step.
 */
public enum CommitDecision {
    /** Do not commit now. */
    SKIP,
    /** Perform a synchronous commit. */
    SYNC,
    /** Perform an asynchronous commit. */
    ASYNC
}
