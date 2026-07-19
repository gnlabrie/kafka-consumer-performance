package com.example.kafkaconsumertest.execution;

import com.example.kafkaconsumertest.config.ConfigurationValidator;
import com.example.kafkaconsumertest.config.EffectiveConfigRenderer;
import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.kafka.ConsumerPropertiesFactory;
import com.example.kafkaconsumertest.kafka.KafkaConsumerFactory;
import com.example.kafkaconsumertest.kafka.SubscriptionService;
import com.example.kafkaconsumertest.processing.DelayGeneratorFactory;
import com.example.kafkaconsumertest.statistics.DroppedStatistics;
import com.example.kafkaconsumertest.statistics.NoOpStatisticsSink;
import com.example.kafkaconsumertest.statistics.StatisticsService;
import com.example.kafkaconsumertest.statistics.StatisticsSink;
import com.example.kafkaconsumertest.summary.SummaryService;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring configuration for execution-layer beans.
 */
@Configuration
public class ExecutionConfiguration {

    /**
     * Shared run controller bean.
     *
     * @param properties application properties
     * @return run controller
     */
    @Bean
    public RunController runController(final KafkaConsumerTestProperties properties) {
        return new RunController(properties.getStop());
    }

    /**
     * Shutdown coordinator bean.
     *
     * @param runController run controller
     * @return shutdown coordinator
     */
    @Bean
    public ShutdownCoordinator shutdownCoordinator(final RunController runController) {
        return new ShutdownCoordinator(runController);
    }

    /**
     * Drop counter holder for statistics overflow tracking.
     *
     * @return dropped statistics holder
     */
    @Bean
    public DroppedStatistics droppedStatistics() {
        return new DroppedStatistics();
    }

    /**
     * Statistics sink bean.
     *
     * @param properties application properties
     * @param runController run controller
     * @param droppedStatistics drop counter holder
     * @return statistics sink
     */
    @Bean
    public StatisticsSink statisticsSink(
            final KafkaConsumerTestProperties properties,
            final RunController runController,
            final DroppedStatistics droppedStatistics) {
        if (properties.getStatistics().isEnabled()) {
            return new StatisticsService(
                    properties,
                    droppedStatistics,
                    () -> runController.requestStop("statistics queue overflow"));
        }
        return new NoOpStatisticsSink(runController);
    }

    /**
     * Configuration validator bean.
     *
     * @return validator
     */
    @Bean
    public ConfigurationValidator configurationValidator() {
        return new ConfigurationValidator();
    }

    /**
     * Effective configuration renderer bean.
     *
     * @return renderer
     */
    @Bean
    public EffectiveConfigRenderer effectiveConfigRenderer() {
        return new EffectiveConfigRenderer();
    }

    /**
     * Delay generator factory bean.
     *
     * @return delay generator factory
     */
    @Bean
    public DelayGeneratorFactory delayGeneratorFactory() {
        return new DelayGeneratorFactory();
    }

    /**
     * Worker factory bean.
     */
    @Bean
    public WorkerFactory workerFactory(
            final KafkaConsumerTestProperties properties,
            final KafkaConsumerFactory kafkaConsumerFactory,
            final ConsumerPropertiesFactory consumerPropertiesFactory,
            final SubscriptionService subscriptionService,
            final DelayGeneratorFactory delayGeneratorFactory,
            final RunController runController,
            final ShutdownCoordinator shutdownCoordinator,
            final StatisticsSink statisticsSink) {
        return new WorkerFactory(
                properties,
                kafkaConsumerFactory,
                consumerPropertiesFactory,
                subscriptionService,
                delayGeneratorFactory,
                runController,
                shutdownCoordinator,
                statisticsSink);
    }

    /**
     * Consumer run coordinator bean.
     */
    @Bean
    public ConsumerRunCoordinator consumerRunCoordinator(
            final KafkaConsumerTestProperties properties,
            final WorkerFactory workerFactory,
            final ShutdownCoordinator shutdownCoordinator) {
        return new ConsumerRunCoordinator(properties, workerFactory, shutdownCoordinator);
    }

    /**
     * Summary service bean.
     *
     * @return summary service
     */
    @Bean
    public SummaryService summaryService() {
        return new SummaryService();
    }
}
