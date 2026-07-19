package com.example.kafkaconsumertest;

import com.example.kafkaconsumertest.execution.RunExecutor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * Spring Boot entry point for the Kafka consumer test tool.
 */
@SpringBootApplication(exclude = KafkaAutoConfiguration.class)
public class KafkaConsumerTestApplication {

    /**
     * Starts the application and exits with the run executor exit code.
     *
     * @param args command-line arguments
     */
    public static void main(final String[] args) {
        final SpringApplication application = new SpringApplication(KafkaConsumerTestApplication.class);
        application.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext context = application.run(args)) {
            final RunExecutor runExecutor = context.getBean(RunExecutor.class);
            System.exit(SpringApplication.exit(context, () -> runExecutor.exitCode()));
        }
    }
}
