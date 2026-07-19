package com.example.kafkaconsumertest.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Spring configuration for typed application properties.
 */
@Configuration
@EnableConfigurationProperties(KafkaConsumerTestProperties.class)
public class ConfigConfiguration {
}
