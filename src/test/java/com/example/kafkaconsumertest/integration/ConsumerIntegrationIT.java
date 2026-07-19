package com.example.kafkaconsumertest.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.example.kafkaconsumertest.config.AutoOffsetReset;
import com.example.kafkaconsumertest.config.CommitMode;
import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.config.ProcessingMode;
import com.example.kafkaconsumertest.config.StopMode;
import com.example.kafkaconsumertest.execution.ConsumerRunCoordinator;
import com.example.kafkaconsumertest.execution.ConsumerWorker;
import com.example.kafkaconsumertest.execution.RunController;
import com.example.kafkaconsumertest.execution.ShutdownCoordinator;
import com.example.kafkaconsumertest.execution.WorkerFactory;
import com.example.kafkaconsumertest.execution.WorkerId;
import com.example.kafkaconsumertest.kafka.ConsumerPropertiesFactory;
import com.example.kafkaconsumertest.kafka.KafkaConsumerFactory;
import com.example.kafkaconsumertest.kafka.SubscriptionService;
import com.example.kafkaconsumertest.processing.DelayGeneratorFactory;
import com.example.kafkaconsumertest.statistics.DroppedStatistics;
import com.example.kafkaconsumertest.statistics.StatisticsService;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
class ConsumerIntegrationIT {

    private static final String TOPIC = "kct-integration-topic";
    private static final int PARTITIONS = 6;
    private static final int MESSAGE_COUNT = 12;
    private static final int TARGET_RECORD_COUNT = 10;

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @TempDir
    Path tempOutputDir;

    @BeforeAll
    static void requireDocker() {
        assumeTrue(
                DockerClientFactory.instance().isDockerAvailable(),
                "Docker is required for integration tests");
    }

    @Test
    void consumesRecordsWithIsolatedWorkers() throws Exception {
        createTopic();
        produceMessages();

        final KafkaConsumerTestProperties properties = integrationProperties();
        final RunController runController = new RunController(properties.getStop());
        final ShutdownCoordinator shutdownCoordinator = new ShutdownCoordinator(runController);
        final DroppedStatistics droppedStatistics = new DroppedStatistics();
        final StatisticsService statisticsService = new StatisticsService(
                properties,
                droppedStatistics,
                () -> runController.requestStop("statistics queue overflow"));
        statisticsService.start(true);

        final ConsumerPropertiesFactory consumerPropertiesFactory = new ConsumerPropertiesFactory(properties);
        final KafkaConsumerFactory kafkaConsumerFactory = new KafkaConsumerFactory(consumerPropertiesFactory);
        final WorkerFactory workerFactory = new WorkerFactory(
                properties,
                kafkaConsumerFactory,
                consumerPropertiesFactory,
                new SubscriptionService(properties),
                new DelayGeneratorFactory(),
                runController,
                shutdownCoordinator,
                statisticsService);

        final ConsumerWorker firstWorker = workerFactory.createWorker(new WorkerId(0));
        final ConsumerWorker secondWorker = workerFactory.createWorker(new WorkerId(1));
        assertThat(firstWorker.consumer()).isNotSameAs(secondWorker.consumer());
        firstWorker.consumer().close();
        secondWorker.consumer().close();

        try {
            final ConsumerRunCoordinator coordinator = new ConsumerRunCoordinator(
                    properties,
                    workerFactory,
                    shutdownCoordinator);
            final int exitCode = coordinator.run();

            assertThat(exitCode).isZero();
            assertThat(runController.isStopRequested()).isTrue();
            assertThat(runController.stopReason()).isEqualTo("record count reached");
            assertThat(countSuccessfulRecords()).isEqualTo(TARGET_RECORD_COUNT);
        } finally {
            statisticsService.close();
        }
    }

    private KafkaConsumerTestProperties integrationProperties() {
        final KafkaConsumerTestProperties properties = new KafkaConsumerTestProperties();
        properties.getConnection().setBootstrapServers(KAFKA.getBootstrapServers());
        properties.getGroup().setGroupId("kct-it-" + UUID.randomUUID());
        properties.getTopics().getTopics().add(TOPIC);
        properties.getWorkers().setCount(2);
        properties.getSecurity().setMode(com.example.kafkaconsumertest.config.SecurityMode.PLAINTEXT);
        properties.getProcessing().setMode(ProcessingMode.NONE);
        properties.getCommit().setMode(CommitMode.SYNC_BATCH);
        properties.getConsumer().setEnableAutoCommit(false);
        properties.getConsumer().setAutoOffsetReset(AutoOffsetReset.EARLIEST);
        properties.getConsumer().setMaxPollRecords(50);
        properties.getConsumer().setFetchMaxWait(Duration.ofMillis(250));
        properties.getStop().setMode(StopMode.RECORD_COUNT);
        properties.getStop().setRecordCount((long) TARGET_RECORD_COUNT);
        properties.getStatistics().setEnabled(true);
        properties.getStatistics().setOutputDirectory(tempOutputDir);
        properties.getSummary().setConsoleEnabled(false);
        properties.getSummary().setJsonEnabled(false);
        return properties;
    }

    private void createTopic() throws ExecutionException, InterruptedException {
        final Properties adminProperties = new Properties();
        adminProperties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        try (AdminClient adminClient = AdminClient.create(adminProperties)) {
            adminClient.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1))).all().get();
        }
    }

    private void produceMessages() {
        final Properties producerProperties = new Properties();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerProperties)) {
            for (int index = 0; index < MESSAGE_COUNT; index++) {
                producer.send(new ProducerRecord<>(TOPIC, null, ("message-" + index).getBytes())).get();
            }
        } catch (ExecutionException | InterruptedException exception) {
            if (exception instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("Failed to produce integration test messages", exception);
        }
    }

    private long countSuccessfulRecords() throws Exception {
        final Path recordsPath = tempOutputDir.resolve(StatisticsService.RECORDS_FILENAME);
        assertThat(recordsPath).exists();
        return Files.lines(recordsPath).skip(1).count();
    }
}
