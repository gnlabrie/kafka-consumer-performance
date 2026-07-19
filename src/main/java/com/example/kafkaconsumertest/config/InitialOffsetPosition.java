package com.example.kafkaconsumertest.config;

/**
 * Where each partition starts when first assigned during a run.
 *
 * <p>{@link #COMMITTED} follows the consumer group committed offset (and
 * {@code auto.offset.reset} when none exists). {@link #EARLIEST} and {@link #LATEST}
 * seek once per partition at first assignment in the run so mid-run rebalances continue
 * from committed positions.
 */
public enum InitialOffsetPosition {

    /** Use committed group offsets (Kafka default behavior). */
    COMMITTED,

    /** Seek to the earliest available offset on first assignment in the run. */
    EARLIEST,

    /** Seek to the end (log high watermark) on first assignment in the run. */
    LATEST
}
