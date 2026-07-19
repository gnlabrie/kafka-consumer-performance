package com.example.kafkaconsumertest.execution;

import com.example.kafkaconsumertest.config.StopMode;
import com.example.kafkaconsumertest.config.SubscriptionMode;
import com.example.kafkaconsumertest.kafka.SubscriptionService;
import com.example.kafkaconsumertest.offset.CommitCoordinator;
import com.example.kafkaconsumertest.offset.CommitDecision;
import com.example.kafkaconsumertest.offset.CommitOutcome;
import com.example.kafkaconsumertest.offset.InitialOffsetSeeker;
import com.example.kafkaconsumertest.offset.OffsetCommitter;
import com.example.kafkaconsumertest.offset.ProcessedOffsetTracker;
import com.example.kafkaconsumertest.processing.DelayGenerator;
import com.example.kafkaconsumertest.processing.InterruptibleSleeper;
import com.example.kafkaconsumertest.processing.ProcessingResult;
import com.example.kafkaconsumertest.processing.ProcessingScope;
import com.example.kafkaconsumertest.processing.ProcessingSimulator;
import com.example.kafkaconsumertest.rebalance.RebalanceEvent;
import com.example.kafkaconsumertest.rebalance.TrackingRebalanceListener;
import com.example.kafkaconsumertest.statistics.CommitStat;
import com.example.kafkaconsumertest.statistics.ErrorSanitizer;
import com.example.kafkaconsumertest.statistics.PollStat;
import com.example.kafkaconsumertest.util.ProducerHeaderReader;
import com.example.kafkaconsumertest.statistics.RecordStat;
import com.example.kafkaconsumertest.statistics.RebalanceStat;
import com.example.kafkaconsumertest.statistics.StatisticsSink;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.WakeupException;

/**
 * Poll-loop worker owning one {@link KafkaConsumer} and its offset, processing, and statistics state.
 */
public final class ConsumerWorker implements Runnable {

    private final WorkerId workerId;
    private final String clientId;
    private final String groupId;
    private final boolean captureProducerHeaders;
    private final KafkaConsumer<byte[], byte[]> consumer;
    private final RunController runController;
    private final ProcessingSimulator processingSimulator;
    private final ProcessingScope processingScope;
    private final DelayGenerator delayGenerator;
    private final InterruptibleSleeper sleeper;
    private final ProcessedOffsetTracker offsetTracker;
    private final OffsetCommitter offsetCommitter;
    private final CommitCoordinator commitCoordinator;
    private final InitialOffsetSeeker initialOffsetSeeker;
    private final StatisticsSink statisticsSink;
    private final SubscriptionService subscriptionService;
    private final TrackingRebalanceListener rebalanceListener;
    private final Duration pollTimeout;
    private final StopMode stopMode;
    private final SubscriptionMode subscriptionMode;
    private final boolean finalSyncCommit;
    private final AtomicReference<WorkerLifecycle> lifecycle = new AtomicReference<>(WorkerLifecycle.CREATED);

    private final Set<TopicPartition> assignedPartitions = new HashSet<>();
    private Instant lastPollStartedAt;
    private Instant lastPollCompletedAt;

    /**
     * Creates a consumer worker with worker-thread-confined dependencies.
     */
    public ConsumerWorker(
            final WorkerId workerId,
            final String clientId,
            final String groupId,
            final boolean captureProducerHeaders,
            final KafkaConsumer<byte[], byte[]> consumer,
            final RunController runController,
            final ProcessingSimulator processingSimulator,
            final ProcessingScope processingScope,
            final DelayGenerator delayGenerator,
            final InterruptibleSleeper sleeper,
            final ProcessedOffsetTracker offsetTracker,
            final OffsetCommitter offsetCommitter,
            final CommitCoordinator commitCoordinator,
            final InitialOffsetSeeker initialOffsetSeeker,
            final StatisticsSink statisticsSink,
            final SubscriptionService subscriptionService,
            final TrackingRebalanceListener rebalanceListener,
            final Duration pollTimeout,
            final StopMode stopMode,
            final SubscriptionMode subscriptionMode,
            final boolean finalSyncCommit) {
        this.workerId = Objects.requireNonNull(workerId, "workerId");
        this.clientId = Objects.requireNonNull(clientId, "clientId");
        this.groupId = groupId == null ? "" : groupId;
        this.captureProducerHeaders = captureProducerHeaders;
        this.consumer = Objects.requireNonNull(consumer, "consumer");
        this.runController = Objects.requireNonNull(runController, "runController");
        this.processingSimulator = Objects.requireNonNull(processingSimulator, "processingSimulator");
        this.processingScope = Objects.requireNonNull(processingScope, "processingScope");
        this.delayGenerator = Objects.requireNonNull(delayGenerator, "delayGenerator");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
        this.offsetTracker = Objects.requireNonNull(offsetTracker, "offsetTracker");
        this.offsetCommitter = Objects.requireNonNull(offsetCommitter, "offsetCommitter");
        this.commitCoordinator = Objects.requireNonNull(commitCoordinator, "commitCoordinator");
        this.initialOffsetSeeker = Objects.requireNonNull(initialOffsetSeeker, "initialOffsetSeeker");
        this.statisticsSink = Objects.requireNonNull(statisticsSink, "statisticsSink");
        this.subscriptionService = Objects.requireNonNull(subscriptionService, "subscriptionService");
        this.rebalanceListener = Objects.requireNonNull(rebalanceListener, "rebalanceListener");
        this.pollTimeout = Objects.requireNonNull(pollTimeout, "pollTimeout");
        this.stopMode = Objects.requireNonNull(stopMode, "stopMode");
        this.subscriptionMode = Objects.requireNonNull(subscriptionMode, "subscriptionMode");
        this.finalSyncCommit = finalSyncCommit;
    }

    /**
     * Returns the worker identifier.
     *
     * @return worker id
     */
    public WorkerId workerId() {
        return workerId;
    }

    /**
     * Returns the worker-owned Kafka consumer.
     *
     * @return consumer instance
     */
    public KafkaConsumer<byte[], byte[]> consumer() {
        return consumer;
    }

    /**
     * Returns the current worker lifecycle state.
     *
     * @return lifecycle state
     */
    public WorkerLifecycle lifecycle() {
        return lifecycle.get();
    }

    @Override
    public void run() {
        lifecycle.set(WorkerLifecycle.STARTING);
        try {
            subscriptionService.apply(consumer, rebalanceListener);
            if (subscriptionMode == SubscriptionMode.ASSIGN) {
                assignedPartitions.addAll(consumer.assignment());
                initialOffsetSeeker.applyIfNeeded(consumer, consumer.assignment());
                if (stopMode == StopMode.END_OFFSET && !consumer.assignment().isEmpty()) {
                    runController.registerEndOffsets(consumer.endOffsets(consumer.assignment()));
                }
            }
            lifecycle.set(WorkerLifecycle.RUNNING);

            while (!shouldExitPollLoop()) {
                final ConsumerRecords<byte[], byte[]> records = pollRecords();
                if (records == null) {
                    break;
                }

                if (records.isEmpty()) {
                    evaluateStopConditions();
                    maybeCommitOnInterval();
                    continue;
                }

                if (runController.isStopRequested() && !runController.shouldDrainCurrentBatch()) {
                    break;
                }

                processRecords(records);
                maybeCommitOnInterval();
                evaluateStopConditions();

                if (runController.isStopRequested() && runController.shouldDrainCurrentBatch()) {
                    break;
                }
            }

            lifecycle.set(WorkerLifecycle.STOPPING);
            if (finalSyncCommit && commitCoordinator.shouldFinalCommit()) {
                executeCommit(CommitDecision.SYNC);
            }
            lifecycle.set(WorkerLifecycle.STOPPED);
        } catch (RuntimeException exception) {
            lifecycle.set(WorkerLifecycle.FAILED);
            runController.requestStop("worker " + workerId.value() + " failed");
            throw exception;
        } finally {
            consumer.close();
        }
    }

    private ConsumerRecords<byte[], byte[]> pollRecords() {
        final long pollStartNanos = System.nanoTime();
        lastPollStartedAt = Instant.now();
        try {
            final ConsumerRecords<byte[], byte[]> records = consumer.poll(pollTimeout);
            lastPollCompletedAt = Instant.now();
            offerPollStat(records.count(), System.nanoTime() - pollStartNanos);
            return records;
        } catch (WakeupException wakeupException) {
            if (runController.isStopRequested()) {
                return null;
            }
            throw wakeupException;
        } catch (RetriableException retriableException) {
            lastPollCompletedAt = Instant.now();
            offerPollStat(0, System.nanoTime() - pollStartNanos);
            return ConsumerRecords.empty();
        }
    }

    private void processRecords(final ConsumerRecords<byte[], byte[]> records) {
        final List<ConsumerRecord<byte[], byte[]>> batch = new ArrayList<>(records.count());
        for (ConsumerRecord<byte[], byte[]> record : records) {
            batch.add(record);
        }

        final int reserved = runController.reserveRecords(batch.size());
        if (reserved <= 0) {
            return;
        }

        final List<ConsumerRecord<byte[], byte[]>> toProcess = batch.subList(0, reserved);
        if (processingScope == ProcessingScope.PER_BATCH) {
            processBatch(toProcess);
        } else {
            for (ConsumerRecord<byte[], byte[]> record : toProcess) {
                processSingleRecord(record);
            }
        }
    }

    private void processBatch(final List<ConsumerRecord<byte[], byte[]>> records) {
        for (ConsumerRecord<byte[], byte[]> record : records) {
            runController.noteRecordReceived();
        }
        final Instant processingStartedAt = Instant.now();
        final ProcessingResult result = processingSimulator.processBatch(delayGenerator, sleeper);
        final Instant processingCompletedAt = Instant.now();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            if (result.success()) {
                offsetTracker.markProcessed(new TopicPartition(record.topic(), record.partition()), record.offset());
            }
            offerRecordStat(record, result, processingStartedAt, processingCompletedAt);
        }
        if (result.success()) {
            maybeCommitAfterBatch();
        }
    }

    private void processSingleRecord(final ConsumerRecord<byte[], byte[]> record) {
        runController.noteRecordReceived();
        final Instant processingStartedAt = Instant.now();
        final ProcessingResult result = processingSimulator.processRecord(delayGenerator, sleeper);
        final Instant processingCompletedAt = Instant.now();
        if (result.success()) {
            offsetTracker.markProcessed(new TopicPartition(record.topic(), record.partition()), record.offset());
            maybeCommitAfterRecord();
        }
        offerRecordStat(record, result, processingStartedAt, processingCompletedAt);
    }

    private void maybeCommitAfterRecord() {
        executeCommit(commitCoordinator.afterRecord());
    }

    private void maybeCommitAfterBatch() {
        executeCommit(commitCoordinator.afterBatch());
    }

    private void maybeCommitOnInterval() {
        executeCommit(commitCoordinator.onInterval());
    }

    private void executeCommit(final CommitDecision decision) {
        if (decision == CommitDecision.SKIP) {
            return;
        }
        final Map<TopicPartition, OffsetAndMetadata> offsets = offsetTracker.offsetsToCommit();
        if (offsets.isEmpty()) {
            return;
        }
        final CommitOutcome outcome;
        if (decision == CommitDecision.SYNC) {
            outcome = offsetCommitter.syncCommit(offsets);
        } else {
            outcome = offsetCommitter.asyncCommit(offsets, asyncOutcome -> offerCommitStat(asyncOutcome));
        }
        offerCommitStat(outcome);
        if (outcome.success()) {
            commitCoordinator.markCommitted();
        }
    }

    private void evaluateStopConditions() {
        runController.evaluateStopConditions();
        if (stopMode == StopMode.END_OFFSET && runController.isEndReached(assignedPartitions, offsetTracker)) {
            runController.requestStop("end offsets reached");
        }
    }

    private boolean shouldExitPollLoop() {
        if (!runController.isStopRequested()) {
            return false;
        }
        return !runController.shouldDrainCurrentBatch();
    }

    private void offerPollStat(final int recordCount, final long durationNanos) {
        final Instant pollStartedAt = lastPollStartedAt != null ? lastPollStartedAt : Instant.now();
        final Instant pollCompletedAt = lastPollCompletedAt != null ? lastPollCompletedAt : Instant.now();
        statisticsSink.offerPoll(new PollStat(
                workerId.value(),
                clientId,
                pollStartedAt,
                pollCompletedAt,
                TimeUnit.NANOSECONDS.toMillis(durationNanos),
                recordCount,
                recordCount == 0));
    }

    private void offerRecordStat(
            final ConsumerRecord<byte[], byte[]> record,
            final ProcessingResult result,
            final Instant processingStartedAt,
            final Instant processingCompletedAt) {
        final ProducerHeaderReader.ProducerHeaders producerHeaders =
                ProducerHeaderReader.read(record, captureProducerHeaders);
        final Optional<Long> endToEndLatencyMs = producerHeaders.createdAtEpochMs()
                .map(createdAt -> processingCompletedAt.toEpochMilli() - createdAt);
        statisticsSink.offerRecord(new RecordStat(
                workerId.value(),
                clientId,
                groupId,
                record.topic(),
                record.partition(),
                record.offset(),
                Instant.ofEpochMilli(record.timestamp()),
                lastPollStartedAt,
                lastPollCompletedAt,
                processingStartedAt,
                processingCompletedAt,
                result.configuredDelay().toMillis(),
                result.actualDuration().toMillis(),
                record.key() == null ? 0 : record.key().length,
                record.value() == null ? 0 : record.value().length,
                result.success(),
                ErrorSanitizer.sanitize(result.error().orElse(null)),
                producerHeaders.createdAtEpochMs(),
                producerHeaders.sequence(),
                producerHeaders.runId(),
                endToEndLatencyMs));
    }

    private void offerCommitStat(final CommitOutcome outcome) {
        statisticsSink.offerCommit(new CommitStat(
                workerId.value(),
                clientId,
                outcome.async(),
                outcome.success(),
                outcome.partitions().size(),
                TimeUnit.NANOSECONDS.toMillis(outcome.durationNanos()),
                ErrorSanitizer.sanitize(outcome.errorMessage()),
                outcome.generation(),
                Instant.now()));
    }

    /**
     * Handles rebalance events emitted by {@link TrackingRebalanceListener}.
     *
     * @param event rebalance event
     */
    void handleRebalanceEvent(final RebalanceEvent event) {
        switch (event.type()) {
            case ASSIGNED -> {
                assignedPartitions.addAll(event.partitions());
                initialOffsetSeeker.applyIfNeeded(consumer, event.partitions());
                if (stopMode == StopMode.END_OFFSET && !event.partitions().isEmpty()) {
                    runController.registerEndOffsets(consumer.endOffsets(event.partitions()));
                }
            }
            case REVOKED, LOST -> {
                assignedPartitions.removeAll(event.partitions());
            }
            default -> {
                // no additional handling
            }
        }
        statisticsSink.offerRebalance(RebalanceStat.fromEvent(event));
    }
}
