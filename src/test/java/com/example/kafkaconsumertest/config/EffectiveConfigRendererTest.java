package com.example.kafkaconsumertest.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class EffectiveConfigRendererTest {

    @Test
    void renderYamlMasksPasswordsJaasAndKeytabPaths() {
        final KafkaConsumerTestProperties properties = new KafkaConsumerTestProperties();
        properties.getConnection().setBootstrapServers(List.of("broker:9092"));
        properties.getGroup().setGroupId("group-a");
        properties.getTopics().getTopics().add("topic-a");
        properties.getSecurity().setMode(SecurityMode.SASL_PLAINTEXT_GSSAPI);
        properties.getSecurity().setPrincipal("kafka-user@EXAMPLE.COM");
        properties.getSecurity().setTruststorePassword("trust-secret");
        properties.getSecurity().setKeystorePassword("keystore-secret");
        properties.getSecurity().setKeyPassword("key-secret");
        properties.getSecurity().setKeytabPath("/etc/security/keytabs/user.keytab");
        properties.getSecurity().setJaasConfig("com.sun.security.auth.module.Krb5LoginModule required;");
        properties.getConsumer().getAdditionalProperties().put("sasl.jaas.config", "secret-jaas-value");
        properties.getStop().setMode(StopMode.DURATION);
        properties.getStop().setDuration(Duration.ofSeconds(10));

        final EffectiveConfigRenderer renderer = new EffectiveConfigRenderer();
        final String yaml = renderer.renderYaml(properties);
        final Map<String, Object> sanitized = renderer.toSanitizedMap(properties);

        assertThat(yaml).contains("***", "ka***@EXAMPLE.COM", "keytabs");
        assertThat(yaml).doesNotContain("trust-secret", "keystore-secret", "key-secret", "secret-jaas-value");

        @SuppressWarnings("unchecked")
        final Map<String, Object> security = (Map<String, Object>) sanitized.get("security");
        assertThat(security.get("truststore-password")).isEqualTo("***");
        assertThat(security.get("keystore-password")).isEqualTo("***");
        assertThat(security.get("key-password")).isEqualTo("***");
        assertThat(security.get("jaas-config")).isEqualTo("***");
        assertThat(security.get("keytab-path").toString()).endsWith("***");
        assertThat(security.get("principal")).isEqualTo("ka***@EXAMPLE.COM");

        @SuppressWarnings("unchecked")
        final Map<String, Object> consumer = (Map<String, Object>) sanitized.get("consumer");
        @SuppressWarnings("unchecked")
        final Map<String, String> additional = (Map<String, String>) consumer.get("additional-properties");
        assertThat(additional.get("sasl.jaas.config")).isEqualTo("***");
    }
}
