package com.example.kafkaconsumertest.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class SecretMaskerTest {

    @Test
    void maskReturnsNullForNullInput() {
        assertThat(SecretMasker.mask(null)).isNull();
    }

    @Test
    void maskReplacesNonBlankValues() {
        assertThat(SecretMasker.mask("super-secret")).isEqualTo("***");
        assertThat(SecretMasker.mask("   ")).isEqualTo("***");
    }

    @Test
    void maskPrincipalPreservesRealmAndLeadingUserPrefix() {
        assertThat(SecretMasker.maskPrincipal("kafka-user@EXAMPLE.COM")).isEqualTo("ka***@EXAMPLE.COM");
        assertThat(SecretMasker.maskPrincipal("a@REALM")).isEqualTo("a***@REALM");
        assertThat(SecretMasker.maskPrincipal("invalid")).isEqualTo("***");
    }

    @Test
    void maskPathPreservesParentDirectory() {
        assertThat(SecretMasker.maskPath("/etc/security/keytabs/user.keytab")).isEqualTo("/etc/security/keytabs/***");
        assertThat(SecretMasker.maskPath("C:\\secrets\\user.keytab")).isEqualTo("C:\\secrets\\***");
        assertThat(SecretMasker.maskPath("filename")).isEqualTo("***");
    }
}
