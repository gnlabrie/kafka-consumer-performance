package com.example.kafkaconsumertest.kafka;

import com.example.kafkaconsumertest.config.AssignmentStrategy;
import com.example.kafkaconsumertest.config.AutoOffsetReset;
import com.example.kafkaconsumertest.config.CommitMode;
import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.config.SubscriptionMode;
import com.example.kafkaconsumertest.execution.WorkerId;
import com.example.kafkaconsumertest.util.SecretMasker;

import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.util.unit.DataSize;

/**
 * Builds native {@link org.apache.kafka.clients.consumer.KafkaConsumer} properties from typed
 * application configuration.
 */
public final class ConsumerPropertiesFactory {

    private static final String DEFAULT_CLIENT_ID_PREFIX = "kct";

    private final KafkaConsumerTestProperties properties;

    /**
     * Creates a factory for the supplied application properties.
     *
     * @param properties root configuration
     */
    public ConsumerPropertiesFactory(final KafkaConsumerTestProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    /**
     * Builds consumer properties for a worker.
     *
     * @param workerId worker identifier used to suffix the client id
     * @return mutable property map suitable for {@code new KafkaConsumer<>(properties)}
     */
    public Map<String, Object> build(final WorkerId workerId) {
        Objects.requireNonNull(workerId, "workerId");
        final Map<String, Object> consumerProperties = new HashMap<>();

        consumerProperties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                String.join(",", properties.getConnection().getBootstrapServers()));
        consumerProperties.put(ConsumerConfig.CLIENT_ID_CONFIG, formatClientId(workerId, properties));
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());

        if (requiresGroupId()) {
            consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, properties.getGroup().getGroupId());
        }

        applyConsumerSettings(consumerProperties);
        applyAssignmentStrategy(consumerProperties);
        applySecurity(consumerProperties);
        applyAdditionalProperties(consumerProperties);

        return consumerProperties;
    }

    /**
     * Returns a sanitized string representation of consumer properties for logging and tests.
     *
     * @param consumerProperties consumer property map
     * @return sanitized description without secret values
     */
    public static String sanitizedDescription(final Map<String, Object> consumerProperties) {
        final Map<String, Object> sanitized = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : consumerProperties.entrySet()) {
            sanitized.put(entry.getKey(), sanitizeValue(entry.getKey(), entry.getValue()));
        }
        return sanitized.toString();
    }

    /**
     * Builds the Kafka client id for a worker without constructing consumer properties.
     *
     * @param workerId worker identifier
     * @return client id
     */
    public String clientId(final WorkerId workerId) {
        return formatClientId(workerId, properties);
    }

    private static String formatClientId(final WorkerId workerId, final KafkaConsumerTestProperties properties) {
        final String prefix = properties.getConnection().getClientIdPrefix();
        final String effectivePrefix = prefix == null || prefix.isBlank() ? DEFAULT_CLIENT_ID_PREFIX : prefix;
        return effectivePrefix + "-" + workerId.value();
    }

    private boolean requiresGroupId() {
        return properties.getSubscription().getMode() != SubscriptionMode.ASSIGN;
    }

    private void applyConsumerSettings(final Map<String, Object> consumerProperties) {
        final KafkaConsumerTestProperties.ConsumerProperties consumer = properties.getConsumer();
        final KafkaConsumerTestProperties.CommitProperties commit = properties.getCommit();

        consumerProperties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, consumer.getMaxPollRecords());
        // Kafka ConfigDef INT configs reject java.lang.Long from Duration.toMillis() / DataSize.toBytes().
        consumerProperties.put(
                ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, toIntMillis(consumer.getMaxPollInterval()));
        consumerProperties.put(
                ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, toIntMillis(consumer.getSessionTimeout()));
        consumerProperties.put(
                ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, toIntMillis(consumer.getHeartbeatInterval()));
        consumerProperties.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, toIntBytes(consumer.getFetchMinBytes()));
        consumerProperties.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, toIntMillis(consumer.getFetchMaxWait()));
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, toAutoOffsetReset(consumer.getAutoOffsetReset()));
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, effectiveEnableAutoCommit(consumer, commit));
    }

    private static int toIntMillis(final Duration duration) {
        return Math.toIntExact(duration.toMillis());
    }

    private static int toIntBytes(final DataSize dataSize) {
        return Math.toIntExact(dataSize.toBytes());
    }

    private void applyAssignmentStrategy(final Map<String, Object> consumerProperties) {
        if (properties.getSubscription().getMode() == SubscriptionMode.ASSIGN) {
            return;
        }
        consumerProperties.put(
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                List.of(assignorClassName(properties.getSubscription().getAssignmentStrategy())));
    }

    private void applySecurity(final Map<String, Object> consumerProperties) {
        final KafkaConsumerTestProperties.SecurityProperties security = properties.getSecurity();
        switch (security.getMode()) {
            case PLAINTEXT -> consumerProperties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "PLAINTEXT");
            case SSL -> {
                consumerProperties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
                applySslTruststore(consumerProperties, security);
            }
            case MTLS -> {
                consumerProperties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
                applySslTruststore(consumerProperties, security);
                applySslKeystore(consumerProperties, security);
            }
            case SASL_PLAINTEXT_GSSAPI -> {
                consumerProperties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT");
                applyGssapi(consumerProperties, security);
            }
            case SASL_SSL_GSSAPI -> {
                consumerProperties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
                applySslTruststore(consumerProperties, security);
                applyGssapi(consumerProperties, security);
            }
            default -> throw new IllegalStateException("Unsupported security mode: " + security.getMode());
        }
    }

    private void applySslTruststore(
            final Map<String, Object> consumerProperties,
            final KafkaConsumerTestProperties.SecurityProperties security) {
        putPath(consumerProperties, SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, security.getTruststorePath());
        consumerProperties.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, security.getTruststorePassword());
        consumerProperties.put(
                SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG,
                security.getEndpointIdentificationAlgorithm());
    }

    private void applySslKeystore(
            final Map<String, Object> consumerProperties,
            final KafkaConsumerTestProperties.SecurityProperties security) {
        putPath(consumerProperties, SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, security.getKeystorePath());
        consumerProperties.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, security.getKeystorePassword());
        if (security.getKeyPassword() != null) {
            consumerProperties.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, security.getKeyPassword());
        }
    }

    private void applyGssapi(
            final Map<String, Object> consumerProperties,
            final KafkaConsumerTestProperties.SecurityProperties security) {
        consumerProperties.put(SaslConfigs.SASL_MECHANISM, "GSSAPI");
        consumerProperties.put(SaslConfigs.SASL_KERBEROS_SERVICE_NAME, security.getServiceName());
        consumerProperties.put(SaslConfigs.SASL_JAAS_CONFIG, buildJaasConfig(security));
    }

    private String buildJaasConfig(final KafkaConsumerTestProperties.SecurityProperties security) {
        if (security.getJaasConfig() != null && !security.getJaasConfig().isBlank()) {
            return security.getJaasConfig();
        }
        final String principal = Objects.requireNonNull(security.getPrincipal(), "security.principal");
        if (security.isUseTicketCache()) {
            return "com.sun.security.auth.module.Krb5LoginModule required "
                    + "useTicketCache=true "
                    + "principal=\"" + principal + "\";";
        }
        final Path keytabPath = Objects.requireNonNull(security.getKeytabPath(), "security.keytab-path");
        return "com.sun.security.auth.module.Krb5LoginModule required "
                + "useKeyTab=true "
                + "storeKey=true "
                + "keyTab=\"" + keytabPath.toAbsolutePath() + "\" "
                + "principal=\"" + principal + "\";";
    }

    private void applyAdditionalProperties(final Map<String, Object> consumerProperties) {
        consumerProperties.putAll(properties.getConsumer().getAdditionalProperties());
    }

    private static boolean effectiveEnableAutoCommit(
            final KafkaConsumerTestProperties.ConsumerProperties consumer,
            final KafkaConsumerTestProperties.CommitProperties commit) {
        if (commit.getMode() == CommitMode.AUTO) {
            return true;
        }
        return false;
    }

    private static String toAutoOffsetReset(final AutoOffsetReset autoOffsetReset) {
        return autoOffsetReset.name().toLowerCase();
    }

    private static String assignorClassName(final AssignmentStrategy strategy) {
        return switch (strategy) {
            case RANGE -> "org.apache.kafka.clients.consumer.RangeAssignor";
            case ROUND_ROBIN -> "org.apache.kafka.clients.consumer.RoundRobinAssignor";
            case STICKY -> "org.apache.kafka.clients.consumer.StickyAssignor";
            case COOPERATIVE_STICKY -> "org.apache.kafka.clients.consumer.CooperativeStickyAssignor";
        };
    }

    private static void putPath(final Map<String, Object> target, final String key, final Path path) {
        if (path != null) {
            target.put(key, path.toString());
        }
    }

    private static Object sanitizeValue(final String key, final Object value) {
        if (value == null) {
            return null;
        }
        if (isSensitiveProperty(key)) {
            return SecretMasker.mask(String.valueOf(value));
        }
        if (value instanceof List<?> list) {
            return list.stream().map(Object::toString).collect(Collectors.toList());
        }
        return value;
    }

    private static boolean isSensitiveProperty(final String key) {
        final String normalized = key.toLowerCase();
        return normalized.contains("password")
                || normalized.contains("jaas")
                || normalized.contains("keytab")
                || normalized.contains("secret")
                || normalized.contains("credential")
                || normalized.contains("token");
    }
}
