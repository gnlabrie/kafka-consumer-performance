package com.example.kafkaconsumertest.config;

/**
 * Action to take when estimated batch processing exceeds {@code max.poll.interval.ms}.
 */
public enum PollIntervalRiskAction {
    IGNORE,
    WARN,
    ERROR
}
