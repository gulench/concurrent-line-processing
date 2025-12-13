package com.example.concurrent.config;

/**
 * Error handling strategy when line processing fails.
 */
public enum ErrorHandlingStrategy {
    /**
     * Fail fast - stop processing the partition when any line fails.
     */
    FAIL_FAST,

    /**
     * Continue processing other lines even when some fail.
     */
    CONTINUE,
}
