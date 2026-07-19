package com.example.kafkaconsumertest.statistics;

import java.util.regex.Pattern;

/**
 * Sanitizes error messages before they are written to CSV or summaries.
 */
public final class ErrorSanitizer {

    private static final int MAX_LENGTH = 500;

    private static final Pattern PASSWORD_PATTERN =
            Pattern.compile("(?i)(password|passwd|secret|token|keytab|jaas)[=:\\s][^\\s,;]+");

    private ErrorSanitizer() {
    }

    /**
     * Truncates and masks sensitive patterns in an error message.
     *
     * @param error raw error message
     * @return sanitized message, or empty string when input is {@code null}
     */
    public static String sanitize(final String error) {
        if (error == null) {
            return "";
        }
        String sanitized = PASSWORD_PATTERN.matcher(error).replaceAll("$1=***");
        if (sanitized.length() > MAX_LENGTH) {
            return sanitized.substring(0, MAX_LENGTH);
        }
        return sanitized;
    }
}
