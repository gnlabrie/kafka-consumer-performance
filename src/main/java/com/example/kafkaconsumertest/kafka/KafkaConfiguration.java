package com.example.kafkaconsumertest.kafka;

import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring configuration for Kafka client beans.
 */
@Configuration
public class KafkaConfiguration {

    /**
     * Consumer properties factory bean.
     *
     * @param properties application properties
     * @return properties factory
     */
    @Bean
    public ConsumerPropertiesFactory consumerPropertiesFactory(final KafkaConsumerTestProperties properties) {
        return new ConsumerPropertiesFactory(properties);
    }

    /**
     * Kafka consumer factory bean.
     *
     * @param consumerPropertiesFactory consumer properties factory
     * @return consumer factory
     */
    @Bean
    public KafkaConsumerFactory kafkaConsumerFactory(final ConsumerPropertiesFactory consumerPropertiesFactory) {
        return new KafkaConsumerFactory(consumerPropertiesFactory);
    }

    /**
     * Subscription service bean.
     *
     * @param properties application properties
     * @return subscription service
     */
    @Bean
    public SubscriptionService subscriptionService(final KafkaConsumerTestProperties properties) {
        return new SubscriptionService(properties);
    }
}
