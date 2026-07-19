package com.example.kafkaconsumertest.execution;

import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.config.StopMode;
import com.example.kafkaconsumertest.offset.ProcessedOffsetTracker;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.common.TopicPartition;

/**
 * Thread-safe controller for run termination, record reservation, and end-offset tracking.
 */
public final class RunController {

    private final StopMode stopMode;
    private final Duration idleTimeout;
    private final boolean drainCurrentBatch;
    private final Instant runStartedAt;
    private final Instant durationDeadline;
    private final AtomicLong remainingRecords;
    private final AtomicBoolean stopRequested = new AtomicBoolean(false);
    private final AtomicLong latestReceiveEpochNanos = new AtomicLong(0L);
    private final ConcurrentHashMap<TopicPartition, Long> endOffsets = new ConcurrentHashMap<>();

    private volatile String stopReason;
    private volatile Instant latestReceiveInstant;

    /**
     * Creates a controller from configured stop properties.
     *
     * @param stop stop configuration
     */
    public RunController(final KafkaConsumerTestProperties.StopProperties stop) {
        this.stopMode = Objects.requireNonNull(stop.getMode(), "stopMode");
        this.idleTimeout = stop.getIdleTimeout();
        this.drainCurrentBatch = stop.isDrainCurrentBatch();
        this.runStartedAt = Instant.now();
        this.durationDeadline = stopMode == StopMode.DURATION && stop.getDuration() != null
                ? runStartedAt.plus(stop.getDuration())
                : null;
        this.remainingRecords = stopMode == StopMode.RECORD_COUNT
                ? new AtomicLong(Objects.requireNonNull(stop.getRecordCount(), "stop.record-count"))
                : new AtomicLong(-1L);
    }

    /**
     * Returns the configured stop mode.
     *
     * @return stop mode
     */
    public StopMode stopMode() {
        return stopMode;
    }

    /**
     * Returns whether workers should finish processing the current poll batch before stopping.
     *
     * @return drain-current-batch flag
     */
    public boolean shouldDrainCurrentBatch() {
        return drainCurrentBatch;
    }

    /**
     * Returns whether a stop has been requested.
     *
     * @return stop flag
     */
    public boolean isStopRequested() {
        return stopRequested.get();
    }

    /**
     * Returns the reason for the stop request when present.
     *
     * @return optional stop reason
     */
    public String stopReason() {
        return stopReason;
    }

    /**
     * Requests run termination with a reason.
     *
     * @param reason human-readable stop reason
     */
    public void requestStop(final String reason) {
        stopRequested.set(true);
        stopReason = reason;
    }

    /**
     * Atomically reserves up to {@code requested} records for global record-count mode.
     *
     * @param requested number of records the caller wants to process
     * @return number of records granted, or {@code requested} when record-count mode is not active
     */
    public int reserveRecords(final int requested) {
        if (stopMode != StopMode.RECORD_COUNT) {
            return requested;
        }
        while (true) {
            final long remaining = remainingRecords.get();
            if (remaining <= 0L) {
                requestStop("record count reached");
                return 0;
            }
            final int granted = (int) Math.min(requested, remaining);
            if (remainingRecords.compareAndSet(remaining, remaining - granted)) {
                if (remaining - granted <= 0L) {
                    requestStop("record count reached");
                }
                return granted;
            }
        }
    }

    /**
     * Updates the latest record receive timestamp used by idle-timeout mode.
     */
    public void noteRecordReceived() {
        latestReceiveInstant = Instant.now();
        latestReceiveEpochNanos.set(System.nanoTime());
    }

    /**
     * Registers end offsets without replacing existing snapshots.
     *
     * @param offsets partition end offsets to snapshot
     */
    public void registerEndOffsets(final Map<TopicPartition, Long> offsets) {
        Objects.requireNonNull(offsets, "offsets");
        offsets.forEach(endOffsets::putIfAbsent);
    }

    /**
     * Returns whether duration mode has exceeded its deadline.
     *
     * @return {@code true} when duration mode is active and the deadline has passed
     */
    public boolean isDurationExpired() {
        return stopMode == StopMode.DURATION
                && durationDeadline != null
                && !Instant.now().isBefore(durationDeadline);
    }

    /**
     * Returns whether idle-timeout mode has exceeded the configured idle period.
     *
     * @return {@code true} when idle-timeout mode is active and idle period elapsed
     */
    public boolean isIdleTimeoutExpired() {
        if (stopMode != StopMode.IDLE_TIMEOUT || idleTimeout == null || idleTimeout.isZero()) {
            return false;
        }
        final Instant reference = latestReceiveInstant != null ? latestReceiveInstant : runStartedAt;
        return Duration.between(reference, Instant.now()).compareTo(idleTimeout) > 0;
    }

    /**
     * Returns whether all supplied assigned partitions reached their snapshotted end offsets.
     *
     * @param assignedPartitions partitions currently assigned to a worker
     * @param offsetTracker      worker-local processed offset tracker
     * @return {@code true} when end-offset mode is active and all assigned partitions are complete
     */
    public boolean isEndReached(
            final Collection<TopicPartition> assignedPartitions,
            final ProcessedOffsetTracker offsetTracker) {
        if (stopMode != StopMode.END_OFFSET || assignedPartitions.isEmpty()) {
            return false;
        }
        final Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> commits =
                offsetTracker.offsetsToCommit();
        for (TopicPartition partition : assignedPartitions) {
            final Long endOffset = endOffsets.get(partition);
            if (endOffset == null) {
                return false;
            }
            final org.apache.kafka.clients.consumer.OffsetAndMetadata processed = commits.get(partition);
            if (processed == null || processed.offset() < endOffset) {
                return false;
            }
        }
        return true;
    }

    /**
     * Evaluates configured stop conditions and requests stop when triggered.
     */
    public void evaluateStopConditions() {
        if (isStopRequested()) {
            return;
        }
        if (isDurationExpired()) {
            requestStop("duration elapsed");
        } else if (isIdleTimeoutExpired()) {
            requestStop("idle timeout elapsed");
        }
    }
}
