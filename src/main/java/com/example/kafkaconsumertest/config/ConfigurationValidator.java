package com.example.kafkaconsumertest.config;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Validates cross-field configuration rules before Kafka connections or output creation.
 */
public final class ConfigurationValidator {

    private static final String PREFIX = "kafka-consumer-test";

    private static final Set<CommitMode> EXPLICIT_COMMIT_MODES = EnumSet.of(
            CommitMode.SYNC_RECORD,
            CommitMode.ASYNC_RECORD,
            CommitMode.SYNC_BATCH,
            CommitMode.ASYNC_BATCH,
            CommitMode.SYNC_INTERVAL,
            CommitMode.ASYNC_INTERVAL);

    private static final Set<CommitMode> INTERVAL_COMMIT_MODES = EnumSet.of(
            CommitMode.SYNC_INTERVAL,
            CommitMode.ASYNC_INTERVAL);

    /**
     * Validates the supplied configuration.
     *
     * @param properties application properties
     * @return validation outcome with errors, warnings, and estimated batch processing duration
     */
    public ValidationResult validate(final KafkaConsumerTestProperties properties) {
        final List<String> errors = new ArrayList<>();
        final List<String> warnings = new ArrayList<>();

        validateWorkers(properties, errors);
        validateConnection(properties, errors);
        validateSubscription(properties, errors);
        validateProcessing(properties, errors);
        validateCommit(properties, errors, warnings);
        validateStop(properties, errors);
        validateSecurity(properties, errors);
        validateStatistics(properties, errors);

        final Optional<Duration> estimatedMaxBatchProcessing = estimateMaxBatchProcessing(properties);
        validatePollIntervalRisk(properties, estimatedMaxBatchProcessing, errors, warnings);

        return new ValidationResult(List.copyOf(errors), List.copyOf(warnings), estimatedMaxBatchProcessing);
    }

    /**
     * Validates configuration and throws when errors are present.
     *
     * @param properties application properties
     * @throws ConfigurationValidationException when validation fails
     */
    public void validateOrThrow(final KafkaConsumerTestProperties properties) {
        final ValidationResult result = validate(properties);
        if (!result.isValid()) {
            throw new ConfigurationValidationException(result.errors());
        }
    }

    private void validateWorkers(final KafkaConsumerTestProperties properties, final List<String> errors) {
        if (properties.getWorkers().getCount() < 1) {
            errors.add(path("workers.count") + " must be >= 1");
        }
    }

    private void validateConnection(final KafkaConsumerTestProperties properties, final List<String> errors) {
        if (properties.getExecutionMode() != ExecutionMode.RUN) {
            return;
        }
        if (properties.getConnection().getBootstrapServers().isEmpty()) {
            errors.add(path("connection.bootstrap-servers") + " is required for execution mode RUN");
        }
    }

    private void validateSubscription(final KafkaConsumerTestProperties properties, final List<String> errors) {
        final SubscriptionMode mode = properties.getSubscription().getMode();
        final KafkaConsumerTestProperties.TopicsProperties topics = properties.getTopics();
        final String groupId = properties.getGroup().getGroupId();

        switch (mode) {
            case TOPICS -> {
                if (isBlank(groupId)) {
                    errors.add(path("group.group-id") + " is required for subscription mode TOPICS");
                }
                if (topics.getTopics().isEmpty()) {
                    errors.add(path("topics.topics") + " must contain at least one topic for subscription mode TOPICS");
                }
                if (!isBlank(topics.getTopicPattern())) {
                    errors.add(path("topics.topic-pattern")
                            + " must not be set for subscription mode TOPICS");
                }
                if (!topics.getAssignments().isEmpty()) {
                    errors.add(path("topics.assignments")
                            + " must not be set for subscription mode TOPICS");
                }
            }
            case PATTERN -> {
                if (isBlank(groupId)) {
                    errors.add(path("group.group-id") + " is required for subscription mode PATTERN");
                }
                if (isBlank(topics.getTopicPattern())) {
                    errors.add(path("topics.topic-pattern")
                            + " is required for subscription mode PATTERN");
                }
                if (!topics.getTopics().isEmpty()) {
                    errors.add(path("topics.topics") + " must not be set for subscription mode PATTERN");
                }
                if (!topics.getAssignments().isEmpty()) {
                    errors.add(path("topics.assignments")
                            + " must not be set for subscription mode PATTERN");
                }
            }
            case ASSIGN -> {
                if (topics.getAssignments().isEmpty()) {
                    errors.add(path("topics.assignments")
                            + " must contain at least one assignment for subscription mode ASSIGN");
                }
                if (!topics.getTopics().isEmpty()) {
                    errors.add(path("topics.topics") + " must not be set for subscription mode ASSIGN");
                }
                if (!isBlank(topics.getTopicPattern())) {
                    errors.add(path("topics.topic-pattern")
                            + " must not be set for subscription mode ASSIGN");
                }
                validateAssignments(topics.getAssignments(), errors);
            }
            default -> errors.add(path("subscription.mode") + " is not supported: " + mode);
        }
    }

    private void validateAssignments(
            final List<TopicPartitionAssignment> assignments,
            final List<String> errors) {
        for (int index = 0; index < assignments.size(); index++) {
            final TopicPartitionAssignment assignment = assignments.get(index);
            final String base = path("topics.assignments[" + index + "]");
            if (isBlank(assignment.getTopic())) {
                errors.add(base + ".topic must be set");
            }
            if (assignment.getPartition() < 0) {
                errors.add(base + ".partition must be >= 0");
            }
        }
    }

    private void validateProcessing(final KafkaConsumerTestProperties properties, final List<String> errors) {
        final KafkaConsumerTestProperties.ProcessingProperties processing = properties.getProcessing();
        switch (processing.getMode()) {
            case NONE -> {
                // no additional constraints
            }
            case FIXED -> {
                if (processing.getFixedDelay() == null || isNonPositive(processing.getFixedDelay())) {
                    errors.add(path("processing.fixed-delay")
                            + " must be set to a positive duration for processing mode FIXED");
                }
            }
            case VARIABLE -> validateVariableProcessing(processing, errors);
            default -> errors.add(path("processing.mode") + " is not supported: " + processing.getMode());
        }
    }

    private void validateVariableProcessing(
            final KafkaConsumerTestProperties.ProcessingProperties processing,
            final List<String> errors) {
        final KafkaConsumerTestProperties.VariableDelayProperties variable = processing.getVariable();
        if (variable.getMin() == null || variable.getMax() == null) {
            errors.add(path("processing.variable.min") + " and " + path("processing.variable.max")
                    + " must be set for processing mode VARIABLE");
        }
        if (variable.getDistribution() == null) {
            errors.add(path("processing.variable.distribution")
                    + " must be set for processing mode VARIABLE");
        }
        if (variable.getMin() != null && variable.getMax() != null
                && variable.getMin().compareTo(variable.getMax()) > 0) {
            errors.add(path("processing.variable.min")
                    + " must be less than or equal to " + path("processing.variable.max"));
        }
        if (variable.getDistribution() == DelayDistribution.NORMAL) {
            if (variable.getMean() == null || isNonPositive(variable.getMean())) {
                errors.add(path("processing.variable.mean")
                        + " must be set to a positive duration for distribution NORMAL");
            }
            if (variable.getStdDev() == null || isNonPositive(variable.getStdDev())) {
                errors.add(path("processing.variable.std-dev")
                        + " must be set to a positive duration for distribution NORMAL");
            }
        }
        if (variable.getDistribution() == DelayDistribution.EXPONENTIAL) {
            if (variable.getMean() == null || isNonPositive(variable.getMean())) {
                errors.add(path("processing.variable.mean")
                        + " must be set to a positive duration for distribution EXPONENTIAL");
            }
        }
    }

    private void validateCommit(
            final KafkaConsumerTestProperties properties,
            final List<String> errors,
            final List<String> warnings) {
        final KafkaConsumerTestProperties.CommitProperties commit = properties.getCommit();
        final KafkaConsumerTestProperties.ConsumerProperties consumer = properties.getConsumer();
        final CommitMode mode = commit.getMode();

        if (INTERVAL_COMMIT_MODES.contains(mode)) {
            if (commit.getInterval() == null || isNonPositive(commit.getInterval())) {
                errors.add(path("commit.interval")
                        + " must be set to a positive duration for commit mode " + mode);
            }
        }

        if (mode == CommitMode.AUTO) {
            if (!consumer.isEnableAutoCommit()) {
                errors.add(path("consumer.enable-auto-commit")
                        + " must be true for commit mode AUTO (or change commit mode to an explicit strategy)");
            }
        } else if (EXPLICIT_COMMIT_MODES.contains(mode) && consumer.isEnableAutoCommit()) {
            errors.add(path("consumer.enable-auto-commit")
                    + " must be false for explicit commit mode " + mode);
        }

        if (mode == CommitMode.NONE && consumer.isEnableAutoCommit()) {
            warnings.add(path("consumer.enable-auto-commit")
                    + " is true while commit mode is NONE; no explicit commits will be performed by the tool");
        }
    }

    private void validateStop(final KafkaConsumerTestProperties properties, final List<String> errors) {
        final KafkaConsumerTestProperties.StopProperties stop = properties.getStop();
        switch (stop.getMode()) {
            case DURATION -> {
                if (stop.getDuration() == null || isNonPositive(stop.getDuration())) {
                    errors.add(path("stop.duration")
                            + " must be set to a positive duration for stop mode DURATION");
                }
            }
            case RECORD_COUNT -> {
                if (stop.getRecordCount() == null || stop.getRecordCount() <= 0) {
                    errors.add(path("stop.record-count")
                            + " must be set to a positive value for stop mode RECORD_COUNT");
                }
            }
            case IDLE_TIMEOUT -> {
                if (stop.getIdleTimeout() == null || isNonPositive(stop.getIdleTimeout())) {
                    errors.add(path("stop.idle-timeout")
                            + " must be set to a positive duration for stop mode IDLE_TIMEOUT");
                }
            }
            case END_OFFSET, CONTINUOUS -> {
                // no additional required fields
            }
            default -> errors.add(path("stop.mode") + " is not supported: " + stop.getMode());
        }
    }

    private void validateSecurity(final KafkaConsumerTestProperties properties, final List<String> errors) {
        final KafkaConsumerTestProperties.SecurityProperties security = properties.getSecurity();
        switch (security.getMode()) {
            case PLAINTEXT -> {
                // no additional constraints
            }
            case SSL -> requirePath(security.getTruststorePath(), path("security.truststore-path"), errors);
            case MTLS -> {
                requirePath(security.getTruststorePath(), path("security.truststore-path"), errors);
                requirePath(security.getKeystorePath(), path("security.keystore-path"), errors);
            }
            case SASL_PLAINTEXT_GSSAPI -> validateGssapi(security, errors, false);
            case SASL_SSL_GSSAPI -> {
                requirePath(security.getTruststorePath(), path("security.truststore-path"), errors);
                validateGssapi(security, errors, true);
            }
            default -> errors.add(path("security.mode") + " is not supported: " + security.getMode());
        }
    }

    private void validateGssapi(
            final KafkaConsumerTestProperties.SecurityProperties security,
            final List<String> errors,
            final boolean ssl) {
        if (isBlank(security.getPrincipal())) {
            errors.add(path("security.principal") + " is required for security mode "
                    + security.getMode());
        }
        if (!security.isUseTicketCache() && isBlank(security.getJaasConfig())) {
            requirePath(security.getKeytabPath(), path("security.keytab-path"), errors);
        }
        if (ssl && security.getTruststorePath() == null) {
            errors.add(path("security.truststore-path")
                    + " is required for security mode SASL_SSL_GSSAPI");
        }
    }

    private void validateStatistics(final KafkaConsumerTestProperties properties, final List<String> errors) {
        if (!properties.getStatistics().isEnabled()) {
            return;
        }
        if (properties.getStatistics().getOutputDirectory() == null) {
            errors.add(path("statistics.output-directory")
                    + " must be set when statistics are enabled");
        }
        if (properties.getStatistics().getQueueCapacity() <= 0) {
            errors.add(path("statistics.queue-capacity") + " must be > 0");
        }
    }

    private void validatePollIntervalRisk(
            final KafkaConsumerTestProperties properties,
            final Optional<Duration> estimatedMaxBatchProcessing,
            final List<String> errors,
            final List<String> warnings) {
        if (estimatedMaxBatchProcessing.isEmpty()) {
            return;
        }
        final Duration estimated = estimatedMaxBatchProcessing.orElseThrow();
        final Duration maxPollInterval = properties.getConsumer().getMaxPollInterval();
        if (maxPollInterval == null || isNonPositive(maxPollInterval)) {
            errors.add(path("consumer.max-poll-interval") + " must be set to a positive duration");
            return;
        }
        if (!estimated.isZero() && estimated.compareTo(maxPollInterval) > 0) {
            final String message = path("consumer.max-poll-interval")
                    + " (" + maxPollInterval.toMillis() + " ms) may be exceeded by estimated batch processing "
                    + "duration (" + estimated.toMillis() + " ms = maxPollRecords "
                    + properties.getConsumer().getMaxPollRecords() + " × max per-record delay "
                    + maxPerRecordDelay(properties.getProcessing()).toMillis()
                    + " ms); reduce processing delay, lower max-poll-records, or increase max-poll-interval";
            switch (properties.getValidation().getPollIntervalRiskAction()) {
                case IGNORE -> {
                    // intentionally no action
                }
                case WARN -> warnings.add(message);
                case ERROR -> errors.add(message);
                default -> errors.add(path("validation.poll-interval-risk-action")
                        + " is not supported: " + properties.getValidation().getPollIntervalRiskAction());
            }
        }
    }

    private Optional<Duration> estimateMaxBatchProcessing(final KafkaConsumerTestProperties properties) {
        final Duration perRecordDelay = maxPerRecordDelay(properties.getProcessing());
        if (perRecordDelay.isZero()) {
            return Optional.of(Duration.ZERO);
        }
        final int maxPollRecords = properties.getConsumer().getMaxPollRecords();
        if (maxPollRecords <= 0) {
            return Optional.empty();
        }
        return Optional.of(perRecordDelay.multipliedBy(maxPollRecords));
    }

    private Duration maxPerRecordDelay(final KafkaConsumerTestProperties.ProcessingProperties processing) {
        return switch (processing.getMode()) {
            case NONE -> Duration.ZERO;
            case FIXED -> processing.getFixedDelay() != null ? processing.getFixedDelay() : Duration.ZERO;
            case VARIABLE -> processing.getVariable().getMax() != null
                    ? processing.getVariable().getMax()
                    : Duration.ZERO;
        };
    }

    private void requirePath(final java.nio.file.Path value, final String propertyPath, final List<String> errors) {
        if (value == null) {
            errors.add(propertyPath + " is required");
        }
    }

    private boolean isBlank(final String value) {
        return value == null || value.isBlank();
    }

    private boolean isNonPositive(final Duration duration) {
        return duration.isZero() || duration.isNegative();
    }

    private String path(final String suffix) {
        return PREFIX + "." + suffix;
    }
}
