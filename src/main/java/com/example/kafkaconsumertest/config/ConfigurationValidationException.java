package com.example.kafkaconsumertest.config;

import java.util.List;

/**
 * Raised when configuration validation fails.
 */
public final class ConfigurationValidationException extends RuntimeException {

    private final List<String> errors;

    /**
     * Creates an exception for the given validation errors.
     *
     * @param errors full property-path error messages
     */
    public ConfigurationValidationException(final List<String> errors) {
        super(formatMessage(errors));
        this.errors = List.copyOf(errors);
    }

    /**
     * Returns the validation errors including full property paths.
     *
     * @return immutable error list
     */
    public List<String> getErrors() {
        return errors;
    }

    private static String formatMessage(final List<String> errors) {
        if (errors == null || errors.isEmpty()) {
            return "Configuration validation failed";
        }
        return "Configuration validation failed: " + String.join("; ", errors);
    }
}
