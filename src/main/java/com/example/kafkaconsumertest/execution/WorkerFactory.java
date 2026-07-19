package com.example.kafkaconsumertest.execution;

import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.kafka.ConsumerPropertiesFactory;
import com.example.kafkaconsumertest.kafka.KafkaConsumerFactory;
import com.example.kafkaconsumertest.kafka.SubscriptionService;
import com.example.kafkaconsumertest.offset.CommitCoordinator;
import com.example.kafkaconsumertest.offset.CommitStrategy;
import com.example.kafkaconsumertest.offset.InitialOffsetSeeker;
import com.example.kafkaconsumertest.offset.OffsetCommitter;
import com.example.kafkaconsumertest.offset.ProcessedOffsetTracker;
import com.example.kafkaconsumertest.processing.DelayGenerator;
import com.example.kafkaconsumertest.processing.DelayGeneratorFactory;
import com.example.kafkaconsumertest.processing.InterruptibleSleeper;
import com.example.kafkaconsumertest.processing.ProcessingSimulator;
import com.example.kafkaconsumertest.rebalance.CommitOnRevokeHandler;
import com.example.kafkaconsumertest.rebalance.TrackingRebalanceListener;
import com.example.kafkaconsumertest.statistics.StatisticsSink;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Creates fully wired {@link ConsumerWorker} instances with isolated consumer state per worker.
 */
public final class WorkerFactory {

    private final KafkaConsumerTestProperties properties;
    private final KafkaConsumerFactory kafkaConsumerFactory;
    private final ConsumerPropertiesFactory consumerPropertiesFactory;
    private final SubscriptionService subscriptionService;
    private final DelayGeneratorFactory delayGeneratorFactory;
    private final RunController runController;
    private final ShutdownCoordinator shutdownCoordinator;
    private final StatisticsSink statisticsSink;
    private final InitialOffsetSeeker initialOffsetSeeker;

    /**
     * Creates a worker factory with shared run infrastructure.
     */
    public WorkerFactory(
            final KafkaConsumerTestProperties properties,
            final KafkaConsumerFactory kafkaConsumerFactory,
            final ConsumerPropertiesFactory consumerPropertiesFactory,
            final SubscriptionService subscriptionService,
            final DelayGeneratorFactory delayGeneratorFactory,
            final RunController runController,
            final ShutdownCoordinator shutdownCoordinator,
            final StatisticsSink statisticsSink) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.kafkaConsumerFactory = Objects.requireNonNull(kafkaConsumerFactory, "kafkaConsumerFactory");
        this.consumerPropertiesFactory = Objects.requireNonNull(consumerPropertiesFactory, "consumerPropertiesFactory");
        this.subscriptionService = Objects.requireNonNull(subscriptionService, "subscriptionService");
        this.delayGeneratorFactory = Objects.requireNonNull(delayGeneratorFactory, "delayGeneratorFactory");
        this.runController = Objects.requireNonNull(runController, "runController");
        this.shutdownCoordinator = Objects.requireNonNull(shutdownCoordinator, "shutdownCoordinator");
        this.statisticsSink = Objects.requireNonNull(statisticsSink, "statisticsSink");
        this.initialOffsetSeeker = new InitialOffsetSeeker(properties.getOffsets().getInitialPosition());
    }

    /**
     * Creates a worker with its own consumer, delay generator, and offset state.
     *
     * @param workerId worker identifier
     * @return configured consumer worker
     */
    public ConsumerWorker createWorker(final WorkerId workerId) {
        final KafkaConsumer<byte[], byte[]> consumer = kafkaConsumerFactory.createConsumer(workerId);
        shutdownCoordinator.registerConsumer(consumer);

        final String clientId = consumerPropertiesFactory.clientId(workerId);
        final ProcessedOffsetTracker offsetTracker = new ProcessedOffsetTracker();
        final OffsetCommitter offsetCommitter = new OffsetCommitter(consumer);
        final CommitStrategy commitStrategy =
                ConfigurationBoundaryMapper.toCommitStrategy(properties.getCommit().getMode());
        final Duration commitInterval = properties.getCommit().getInterval() != null
                ? properties.getCommit().getInterval()
                : Duration.ZERO;
        final CommitCoordinator commitCoordinator = new CommitCoordinator(commitStrategy, commitInterval);
        final DelayGenerator delayGenerator = delayGeneratorFactory.create(
                ConfigurationBoundaryMapper.toProcessingDelayConfig(properties.getProcessing()));
        final ProcessingSimulator processingSimulator = new ProcessingSimulator(
                ConfigurationBoundaryMapper.toProcessingScope(properties.getProcessing().getScope()));

        final ConsumerWorker[] workerHolder = new ConsumerWorker[1];
        final CommitOnRevokeHandler revokeHandler = createCommitOnRevokeHandler(offsetTracker, offsetCommitter);
        final TrackingRebalanceListener rebalanceListener = new TrackingRebalanceListener(
                workerId.value(),
                clientId,
                event -> workerHolder[0].handleRebalanceEvent(event),
                properties.getCommit().isCommitOnRevoke() ? revokeHandler : null);

        final ConsumerWorker worker = new ConsumerWorker(
                workerId,
                clientId,
                properties.getGroup().getGroupId(),
                properties.getStatistics().isCaptureProducerHeaders(),
                consumer,
                runController,
                processingSimulator,
                ConfigurationBoundaryMapper.toProcessingScope(properties.getProcessing().getScope()),
                delayGenerator,
                new InterruptibleSleeper(),
                offsetTracker,
                offsetCommitter,
                commitCoordinator,
                initialOffsetSeeker,
                statisticsSink,
                subscriptionService,
                rebalanceListener,
                properties.getConsumer().getFetchMaxWait(),
                properties.getStop().getMode(),
                properties.getSubscription().getMode(),
                properties.getCommit().isFinalSyncCommit());
        workerHolder[0] = worker;
        return worker;
    }

    private CommitOnRevokeHandler createCommitOnRevokeHandler(
            final ProcessedOffsetTracker offsetTracker,
            final OffsetCommitter offsetCommitter) {
        return revokedPartitions -> commitRevokedPartitions(offsetTracker, offsetCommitter, revokedPartitions);
    }

    private static boolean commitRevokedPartitions(
            final ProcessedOffsetTracker offsetTracker,
            final OffsetCommitter offsetCommitter,
            final Collection<TopicPartition> revokedPartitions) {
        final Map<TopicPartition, OffsetAndMetadata> allOffsets = offsetTracker.offsetsToCommit();
        final Map<TopicPartition, OffsetAndMetadata> revokedOffsets = new HashMap<>();
        for (TopicPartition partition : revokedPartitions) {
            if (allOffsets.containsKey(partition)) {
                revokedOffsets.put(partition, allOffsets.get(partition));
            }
        }
        boolean success = true;
        if (!revokedOffsets.isEmpty()) {
            success = offsetCommitter.syncCommit(revokedOffsets).success();
        }
        offsetTracker.clear(revokedPartitions);
        return success;
    }
}
