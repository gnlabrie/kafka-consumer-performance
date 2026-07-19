package com.example.kafkaconsumertest.execution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.kafka.ConsumerPropertiesFactory;
import com.example.kafkaconsumertest.kafka.KafkaConsumerFactory;
import com.example.kafkaconsumertest.kafka.SubscriptionService;
import com.example.kafkaconsumertest.processing.DelayGeneratorFactory;
import com.example.kafkaconsumertest.statistics.StatisticsSink;

import java.time.Duration;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class WorkerIsolationTest {

    @Mock
    private KafkaConsumerFactory kafkaConsumerFactory;

    @Test
    void factoryCreatesSeparateConsumerInstancesPerWorker() {
        final KafkaConsumer<byte[], byte[]> firstConsumer = mock(KafkaConsumer.class);
        final KafkaConsumer<byte[], byte[]> secondConsumer = mock(KafkaConsumer.class);
        when(kafkaConsumerFactory.createConsumer(new WorkerId(0))).thenReturn(firstConsumer);
        when(kafkaConsumerFactory.createConsumer(new WorkerId(1))).thenReturn(secondConsumer);

        final KafkaConsumerTestProperties properties = new KafkaConsumerTestProperties();
        properties.getConnection().setBootstrapServers("localhost:9092");
        properties.getGroup().setGroupId("isolation-group");
        properties.getTopics().getTopics().add("topic-a");
        properties.getWorkers().setCount(2);
        properties.getStop().setDuration(Duration.ofSeconds(30));

        final RunController runController = new RunController(properties.getStop());
        final ShutdownCoordinator shutdownCoordinator = new ShutdownCoordinator(runController);
        final StatisticsSink statisticsSink = mock(StatisticsSink.class);
        final WorkerFactory workerFactory = new WorkerFactory(
                properties,
                kafkaConsumerFactory,
                new ConsumerPropertiesFactory(properties),
                new SubscriptionService(properties),
                new DelayGeneratorFactory(),
                runController,
                shutdownCoordinator,
                statisticsSink);

        final ConsumerWorker firstWorker = workerFactory.createWorker(new WorkerId(0));
        final ConsumerWorker secondWorker = workerFactory.createWorker(new WorkerId(1));

        assertThat(firstWorker.consumer()).isSameAs(firstConsumer);
        assertThat(secondWorker.consumer()).isSameAs(secondConsumer);
        assertThat(firstWorker.consumer()).isNotSameAs(secondWorker.consumer());
    }
}
