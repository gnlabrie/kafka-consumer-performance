package com.example.kafkaconsumertest.config;

/**
 * How the consumer selects topic partitions to consume.
 */
public enum SubscriptionMode {
    TOPICS,
    PATTERN,
    ASSIGN
}
