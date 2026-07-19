package com.example.kafkaconsumertest.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.config.SecurityMode;
import com.example.kafkaconsumertest.execution.WorkerId;

import java.nio.file.Paths;
import java.time.Duration;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.junit.jupiter.api.Test;
import org.springframework.util.unit.DataSize;

class ConsumerPropertiesFactoryTest {

    @Test
    void durationAndDataSizeConfigsAreIntNotLong() {
        final KafkaConsumerTestProperties properties = new KafkaConsumerTestProperties();
        properties.getConnection().setBootstrapServers("localhost:9092");
        properties.getGroup().setGroupId("test-group");
        properties.getConsumer().setSessionTimeout(Duration.ofSeconds(45));
        properties.getConsumer().setHeartbeatInterval(Duration.ofSeconds(3));
        properties.getConsumer().setMaxPollInterval(Duration.ofMinutes(5));
        properties.getConsumer().setFetchMaxWait(Duration.ofMillis(500));
        properties.getConsumer().setFetchMinBytes(DataSize.ofBytes(1));

        final Map<String, Object> consumerProperties =
                new ConsumerPropertiesFactory(properties).build(new WorkerId(0));

        assertThat(consumerProperties.get(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG))
                .isEqualTo(45_000)
                .isInstanceOf(Integer.class);
        assertThat(consumerProperties.get(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG))
                .isEqualTo(3_000)
                .isInstanceOf(Integer.class);
        assertThat(consumerProperties.get(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG))
                .isEqualTo(300_000)
                .isInstanceOf(Integer.class);
        assertThat(consumerProperties.get(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG))
                .isEqualTo(500)
                .isInstanceOf(Integer.class);
        assertThat(consumerProperties.get(ConsumerConfig.FETCH_MIN_BYTES_CONFIG))
                .isEqualTo(1)
                .isInstanceOf(Integer.class);
    }

    @Test
    void sanitizedDescriptionMasksSecretsButRetainsPaths() {
        final KafkaConsumerTestProperties properties = new KafkaConsumerTestProperties();
        properties.getConnection().setBootstrapServers("localhost:9092");
        properties.getGroup().setGroupId("test-group");
        properties.getSecurity().setMode(SecurityMode.SASL_SSL_GSSAPI);
        properties.getSecurity().setTruststorePath(Paths.get("/secrets/truststore.jks"));
        properties.getSecurity().setTruststorePassword("trust-secret");
        properties.getSecurity().setPrincipal("user@EXAMPLE.COM");
        properties.getSecurity().setKeytabPath(Paths.get("/secrets/user.keytab"));
        properties.getSecurity().setJaasConfig("secret-jaas");

        final ConsumerPropertiesFactory factory = new ConsumerPropertiesFactory(properties);
        final Map<String, Object> consumerProperties = factory.build(new WorkerId(0));
        final String sanitized = ConsumerPropertiesFactory.sanitizedDescription(consumerProperties);

        assertThat(consumerProperties.get(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG).toString()
                .replace('\\', '/')).isEqualTo("/secrets/truststore.jks");
        assertThat(consumerProperties.get(ConsumerConfig.GROUP_ID_CONFIG)).isEqualTo("test-group");
        assertThat(consumerProperties.get(SaslConfigs.SASL_JAAS_CONFIG)).isEqualTo("secret-jaas");

        assertThat(sanitized).contains("truststore.jks");
        assertThat(sanitized).doesNotContain("trust-secret");
        assertThat(sanitized).doesNotContain("secret-jaas");
        assertThat(sanitized).contains(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG + "=***");
        assertThat(sanitized).contains(SaslConfigs.SASL_JAAS_CONFIG + "=***");
    }
}
