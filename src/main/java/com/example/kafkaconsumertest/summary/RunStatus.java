package com.example.kafkaconsumertest.summary;

/**
 * Final run status for console and JSON summaries.
 */
public enum RunStatus {
    /** Run completed successfully with complete statistics. */
    COMPLETED,
    /** Run ended with dropped statistics or partial output. */
    INCOMPLETE,
    /** Run failed before normal completion. */
    FAILED
}
