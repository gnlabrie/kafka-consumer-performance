package com.example.kafkaconsumertest.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class ConfigurationValidatorTest {

    private ConfigurationValidator validator;

    @BeforeEach
    void setUp() {
        validator = new ConfigurationValidator();
    }

    @Test
    void validConfigurationPassesValidation() {
        final ValidationResult result = validator.validate(validProperties());

        assertThat(result.isValid()).isTrue();
        assertThat(result.errors()).isEmpty();
    }

    @Test
    void validateOrThrowAcceptsValidConfiguration() {
        assertThatCode(() -> validator.validateOrThrow(validProperties()))
                .doesNotThrowAnyException();
    }

    @Test
    void missingGroupIdFailsForTopicsSubscription() {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getGroup().setGroupId(null);

        final ValidationResult result = validator.validate(properties);

        assertThat(result.isValid()).isFalse();
        assertThat(result.errors()).anyMatch(error -> error.contains("kafka-consumer-test.group.group-id"));
    }

    @Test
    void fixedProcessingWithoutDelayFailsValidation() {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getProcessing().setMode(ProcessingMode.FIXED);
        properties.getProcessing().setFixedDelay(null);

        final ValidationResult result = validator.validate(properties);

        assertThat(result.isValid()).isFalse();
        assertThat(result.errors()).anyMatch(error -> error.contains("kafka-consumer-test.processing.fixed-delay"));
    }

    @Test
    void variableProcessingRequiresMinMaxAndDistribution() {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getProcessing().setMode(ProcessingMode.VARIABLE);
        properties.getProcessing().getVariable().setMin(null);
        properties.getProcessing().getVariable().setMax(null);
        properties.getProcessing().getVariable().setDistribution(null);

        final ValidationResult result = validator.validate(properties);

        assertThat(result.isValid()).isFalse();
        assertThat(result.errors()).anyMatch(error -> error.contains("kafka-consumer-test.processing.variable.min"));
        assertThat(result.errors()).anyMatch(error -> error.contains("kafka-consumer-test.processing.variable.distribution"));
    }

    @Test
    void variableProcessingRejectsMinGreaterThanMax() {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getProcessing().setMode(ProcessingMode.VARIABLE);
        properties.getProcessing().getVariable().setMin(Duration.ofMillis(50));
        properties.getProcessing().getVariable().setMax(Duration.ofMillis(10));
        properties.getProcessing().getVariable().setDistribution(DelayDistribution.UNIFORM);

        final ValidationResult result = validator.validate(properties);

        assertThat(result.isValid()).isFalse();
        assertThat(result.errors()).anyMatch(error -> error.contains("kafka-consumer-test.processing.variable.min")
                && error.contains("kafka-consumer-test.processing.variable.max"));
    }

    @Test
    void autoCommitModeRequiresEnableAutoCommitTrue() {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getCommit().setMode(CommitMode.AUTO);
        properties.getConsumer().setEnableAutoCommit(false);

        final ValidationResult result = validator.validate(properties);

        assertThat(result.isValid()).isFalse();
        assertThat(result.errors()).anyMatch(error -> error.contains("kafka-consumer-test.consumer.enable-auto-commit")
                && error.contains("AUTO"));
    }

    @Test
    void explicitCommitModeRequiresEnableAutoCommitFalse() {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getCommit().setMode(CommitMode.SYNC_BATCH);
        properties.getConsumer().setEnableAutoCommit(true);

        final ValidationResult result = validator.validate(properties);

        assertThat(result.isValid()).isFalse();
        assertThat(result.errors()).anyMatch(error -> error.contains("kafka-consumer-test.consumer.enable-auto-commit")
                && error.contains("SYNC_BATCH"));
    }

    @Test
    void pollIntervalRiskWithErrorActionFailsValidation() {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getProcessing().setMode(ProcessingMode.FIXED);
        properties.getProcessing().setFixedDelay(Duration.ofSeconds(1));
        properties.getConsumer().setMaxPollRecords(10);
        properties.getConsumer().setMaxPollInterval(Duration.ofSeconds(5));
        properties.getValidation().setPollIntervalRiskAction(PollIntervalRiskAction.ERROR);

        final ValidationResult result = validator.validate(properties);

        assertThat(result.isValid()).isFalse();
        assertThat(result.errors()).anyMatch(error -> error.contains("kafka-consumer-test.consumer.max-poll-interval"));
        assertThat(result.estimatedMaxBatchProcessing()).contains(Duration.ofSeconds(10));
    }

    @ParameterizedTest
    @EnumSource(value = StopMode.class, names = {"END_OFFSET", "CONTINUOUS"})
    void endOffsetAndContinuousStopModesRequireNoExtraFields(final StopMode stopMode) {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getStop().setMode(stopMode);
        properties.getStop().setDuration(null);
        properties.getStop().setRecordCount(null);
        properties.getStop().setIdleTimeout(null);

        final ValidationResult result = validator.validate(properties);

        assertThat(result.isValid()).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = StopMode.class, names = {"DURATION", "RECORD_COUNT", "IDLE_TIMEOUT"})
    void stopModesRequireConfiguredValues(final StopMode stopMode) {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getStop().setMode(stopMode);
        properties.getStop().setDuration(null);
        properties.getStop().setRecordCount(null);
        properties.getStop().setIdleTimeout(null);

        final ValidationResult result = validator.validate(properties);

        assertThat(result.isValid()).isFalse();
        assertThat(result.errors()).isNotEmpty();
    }

    @Test
    void validateOrThrowThrowsWithErrors() {
        final KafkaConsumerTestProperties properties = validProperties();
        properties.getGroup().setGroupId("");

        assertThatThrownBy(() -> validator.validateOrThrow(properties))
                .isInstanceOf(ConfigurationValidationException.class)
                .satisfies(exception -> assertThat(((ConfigurationValidationException) exception).getErrors())
                        .anyMatch(error -> error.contains("kafka-consumer-test.group.group-id")));
    }

    private static KafkaConsumerTestProperties validProperties() {
        final KafkaConsumerTestProperties properties = new KafkaConsumerTestProperties();
        properties.getConnection().setBootstrapServers(List.of("localhost:9092"));
        properties.getGroup().setGroupId("test-group");
        properties.getTopics().getTopics().add("test-topic");
        properties.getWorkers().setCount(1);
        properties.getProcessing().setMode(ProcessingMode.NONE);
        properties.getCommit().setMode(CommitMode.NONE);
        properties.getConsumer().setEnableAutoCommit(false);
        properties.getStop().setMode(StopMode.DURATION);
        properties.getStop().setDuration(Duration.ofSeconds(30));
        properties.getStatistics().setEnabled(true);
        properties.getStatistics().setOutputDirectory(Path.of("output"));
        return properties;
    }
}
