package com.example.kafkaconsumertest.rebalance;

/**
 * Rebalance lifecycle event type recorded by {@link TrackingRebalanceListener}.
 */
public enum RebalanceEventType {
    /** Partitions were assigned to the worker consumer. */
    ASSIGNED,
    /** Partitions were revoked before reassignment. */
    REVOKED,
    /** Partitions were lost without a clean revoke. */
    LOST
}
