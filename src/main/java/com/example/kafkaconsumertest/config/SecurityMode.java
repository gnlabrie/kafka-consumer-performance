package com.example.kafkaconsumertest.config;

/**
 * Kafka client security protocol and authentication mode.
 */
public enum SecurityMode {
    PLAINTEXT,
    SSL,
    MTLS,
    SASL_PLAINTEXT_GSSAPI,
    SASL_SSL_GSSAPI
}
