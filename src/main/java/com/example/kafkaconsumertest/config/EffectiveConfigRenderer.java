package com.example.kafkaconsumertest.config;

import com.example.kafkaconsumertest.util.SecretMasker;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.util.unit.DataSize;

/**
 * Renders a sanitized view of the effective configuration for inspection and summaries.
 */
public final class EffectiveConfigRenderer {

    private final ObjectMapper yamlMapper;

    /**
     * Creates a renderer with a YAML mapper suitable for human-readable output.
     */
    public EffectiveConfigRenderer() {
        this.yamlMapper = new ObjectMapper(new YAMLFactory())
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    /**
     * Renders sanitized configuration as YAML.
     *
     * @param properties application properties
     * @return sanitized YAML text
     */
    public String renderYaml(final KafkaConsumerTestProperties properties) {
        try {
            return yamlMapper.writeValueAsString(Map.of("kafka-consumer-test", toSanitizedMap(properties)));
        } catch (Exception exception) {
            throw new IllegalStateException("Failed to render effective configuration", exception);
        }
    }

    /**
     * Renders sanitized configuration as a map suitable for JSON or YAML serialization.
     *
     * @param properties application properties
     * @return sanitized configuration map
     */
    public Map<String, Object> toSanitizedMap(final KafkaConsumerTestProperties properties) {
        final Map<String, Object> root = new LinkedHashMap<>();
        root.put("execution-mode", properties.getExecutionMode());
        root.put("run", runMap(properties.getRun()));
        root.put("connection", connectionMap(properties.getConnection()));
        root.put("topics", topicsMap(properties.getTopics()));
        root.put("group", groupMap(properties.getGroup()));
        root.put("workers", Map.of("count", properties.getWorkers().getCount()));
        root.put("security", securityMap(properties.getSecurity()));
        root.put("subscription", subscriptionMap(properties.getSubscription()));
        root.put("consumer", consumerMap(properties.getConsumer(), properties.getCommit()));
        root.put("offsets", offsetsMap(properties.getOffsets()));
        root.put("processing", processingMap(properties.getProcessing()));
        root.put("commit", commitMap(properties.getCommit()));
        root.put("stop", stopMap(properties.getStop()));
        root.put("statistics", statisticsMap(properties.getStatistics()));
        root.put("summary", summaryMap(properties.getSummary()));
        root.put("validation", Map.of(
                "poll-interval-risk-action", properties.getValidation().getPollIntervalRiskAction()));
        return root;
    }

    private Map<String, Object> runMap(final KafkaConsumerTestProperties.RunProperties run) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("name", run.getName());
        map.put("description", run.getDescription());
        map.put("tags", run.getTags());
        return map;
    }

    private Map<String, Object> connectionMap(final KafkaConsumerTestProperties.ConnectionProperties connection) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("bootstrap-servers", connection.getBootstrapServers());
        map.put("client-id-prefix", connection.getClientIdPrefix());
        return map;
    }

    private Map<String, Object> topicsMap(final KafkaConsumerTestProperties.TopicsProperties topics) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("topics", topics.getTopics());
        map.put("topic-pattern", topics.getTopicPattern());
        map.put("assignments", assignmentMaps(topics.getAssignments()));
        return map;
    }

    private List<Map<String, Object>> assignmentMaps(final List<TopicPartitionAssignment> assignments) {
        final List<Map<String, Object>> maps = new ArrayList<>();
        for (final TopicPartitionAssignment assignment : assignments) {
            final Map<String, Object> map = new LinkedHashMap<>();
            map.put("topic", assignment.getTopic());
            map.put("partition", assignment.getPartition());
            maps.add(map);
        }
        return maps;
    }

    private Map<String, Object> groupMap(final KafkaConsumerTestProperties.GroupProperties group) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("group-id", group.getGroupId());
        return map;
    }

    private Map<String, Object> securityMap(final KafkaConsumerTestProperties.SecurityProperties security) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("mode", security.getMode());
        map.put("truststore-path", pathValue(security.getTruststorePath()));
        map.put("truststore-password", SecretMasker.mask(security.getTruststorePassword()));
        map.put("keystore-path", pathValue(security.getKeystorePath()));
        map.put("keystore-password", SecretMasker.mask(security.getKeystorePassword()));
        map.put("key-password", SecretMasker.mask(security.getKeyPassword()));
        map.put("endpoint-identification-algorithm", security.getEndpointIdentificationAlgorithm());
        map.put("keytab-path", security.getKeytabPath() == null
                ? null
                : SecretMasker.maskPath(security.getKeytabPath().toString()));
        map.put("principal", SecretMasker.maskPrincipal(security.getPrincipal()));
        map.put("use-ticket-cache", security.isUseTicketCache());
        map.put("service-name", security.getServiceName());
        map.put("jaas-config", SecretMasker.mask(security.getJaasConfig()));
        return map;
    }

    private Map<String, Object> subscriptionMap(final KafkaConsumerTestProperties.SubscriptionProperties subscription) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("mode", subscription.getMode());
        map.put("assignment-strategy", subscription.getAssignmentStrategy());
        return map;
    }

    private Map<String, Object> consumerMap(
            final KafkaConsumerTestProperties.ConsumerProperties consumer,
            final KafkaConsumerTestProperties.CommitProperties commit) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("max-poll-records", consumer.getMaxPollRecords());
        map.put("max-poll-interval", formatDuration(consumer.getMaxPollInterval()));
        map.put("session-timeout", formatDuration(consumer.getSessionTimeout()));
        map.put("heartbeat-interval", formatDuration(consumer.getHeartbeatInterval()));
        map.put("fetch-min-bytes", formatDataSize(consumer.getFetchMinBytes()));
        map.put("fetch-max-wait", formatDuration(consumer.getFetchMaxWait()));
        map.put("auto-offset-reset", consumer.getAutoOffsetReset());
        map.put("enable-auto-commit", effectiveEnableAutoCommit(consumer, commit));
        map.put("additional-properties", sanitizeAdditionalProperties(consumer.getAdditionalProperties()));
        return map;
    }

    private Map<String, Object> offsetsMap(final KafkaConsumerTestProperties.OffsetsProperties offsets) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("initial-position", offsets.getInitialPosition());
        return map;
    }

    private Map<String, Object> processingMap(final KafkaConsumerTestProperties.ProcessingProperties processing) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("mode", processing.getMode());
        map.put("scope", processing.getScope());
        map.put("fixed-delay", formatDuration(processing.getFixedDelay()));
        map.put("variable", variableMap(processing.getVariable()));
        return map;
    }

    private Map<String, Object> variableMap(final KafkaConsumerTestProperties.VariableDelayProperties variable) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("min", formatDuration(variable.getMin()));
        map.put("max", formatDuration(variable.getMax()));
        map.put("mean", formatDuration(variable.getMean()));
        map.put("std-dev", formatDuration(variable.getStdDev()));
        map.put("distribution", variable.getDistribution());
        map.put("seed", variable.getSeed());
        return map;
    }

    private Map<String, Object> commitMap(final KafkaConsumerTestProperties.CommitProperties commit) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("mode", commit.getMode());
        map.put("interval", formatDuration(commit.getInterval()));
        map.put("commit-on-revoke", commit.isCommitOnRevoke());
        map.put("final-sync-commit", commit.isFinalSyncCommit());
        return map;
    }

    private Map<String, Object> stopMap(final KafkaConsumerTestProperties.StopProperties stop) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("mode", stop.getMode());
        map.put("duration", formatDuration(stop.getDuration()));
        map.put("record-count", stop.getRecordCount());
        map.put("idle-timeout", formatDuration(stop.getIdleTimeout()));
        map.put("drain-current-batch", stop.isDrainCurrentBatch());
        return map;
    }

    private Map<String, Object> statisticsMap(final KafkaConsumerTestProperties.StatisticsProperties statistics) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("enabled", statistics.isEnabled());
        map.put("output-directory", pathValue(statistics.getOutputDirectory()));
        map.put("queue-capacity", statistics.getQueueCapacity());
        map.put("shutdown-on-overflow", statistics.isShutdownOnOverflow());
        map.put("capture-producer-headers", statistics.isCaptureProducerHeaders());
        return map;
    }

    private Map<String, Object> summaryMap(final KafkaConsumerTestProperties.SummaryProperties summary) {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("console-enabled", summary.isConsoleEnabled());
        map.put("json-enabled", summary.isJsonEnabled());
        map.put("json-filename", summary.getJsonFilename());
        return map;
    }

    private boolean effectiveEnableAutoCommit(
            final KafkaConsumerTestProperties.ConsumerProperties consumer,
            final KafkaConsumerTestProperties.CommitProperties commit) {
        if (commit.getMode() == CommitMode.AUTO) {
            return true;
        }
        return consumer.isEnableAutoCommit();
    }

    private Map<String, String> sanitizeAdditionalProperties(final Map<String, String> additionalProperties) {
        final Map<String, String> sanitized = new LinkedHashMap<>();
        for (final Map.Entry<String, String> entry : additionalProperties.entrySet()) {
            if (isSensitiveProperty(entry.getKey())) {
                sanitized.put(entry.getKey(), SecretMasker.mask(entry.getValue()));
            } else {
                sanitized.put(entry.getKey(), entry.getValue());
            }
        }
        return sanitized;
    }

    private boolean isSensitiveProperty(final String key) {
        final String normalized = key.toLowerCase();
        return normalized.contains("password")
                || normalized.contains("secret")
                || normalized.contains("jaas")
                || normalized.contains("keytab")
                || normalized.contains("credential")
                || normalized.contains("token");
    }

    private String pathValue(final Path path) {
        return path == null ? null : path.toString();
    }

    private String formatDuration(final Duration duration) {
        return duration == null ? null : duration.toString();
    }

    private String formatDataSize(final DataSize dataSize) {
        return dataSize == null ? null : dataSize.toString();
    }
}
