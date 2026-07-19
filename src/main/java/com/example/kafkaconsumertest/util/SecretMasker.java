package com.example.kafkaconsumertest.util;

/**
 * Masks sensitive configuration values for logs, summaries, and effective-config output.
 */
public final class SecretMasker {

    private static final String MASK = "***";

    private SecretMasker() {
    }

    /**
     * Replaces a secret value with a fixed mask.
     *
     * @param value secret value
     * @return masked value, or {@code null} when input is {@code null}
     */
    public static String mask(final String value) {
        if (value == null) {
            return null;
        }
        if (value.isBlank()) {
            return MASK;
        }
        return MASK;
    }

    /**
     * Partially masks a Kerberos principal, preserving the leading user portion when possible.
     *
     * @param principal Kerberos principal
     * @return partially masked principal
     */
    public static String maskPrincipal(final String principal) {
        if (principal == null) {
            return null;
        }
        if (principal.isBlank()) {
            return MASK;
        }
        final int atIndex = principal.indexOf('@');
        if (atIndex <= 0) {
            return MASK;
        }
        final String user = principal.substring(0, atIndex);
        if (user.length() <= 2) {
            return user.charAt(0) + MASK + principal.substring(atIndex);
        }
        return user.substring(0, 2) + MASK + principal.substring(atIndex);
    }

    /**
     * Masks a filesystem path while preserving parent directory segments when possible.
     *
     * @param path sensitive path such as a keytab location
     * @return masked path representation
     */
    public static String maskPath(final String path) {
        if (path == null) {
            return null;
        }
        if (path.isBlank()) {
            return MASK;
        }
        final int lastSeparator = Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'));
        if (lastSeparator < 0) {
            return MASK;
        }
        return path.substring(0, lastSeparator + 1) + MASK;
    }
}
