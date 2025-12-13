package com.example.concurrent.observability;

/**
 * Represents a span in a distributed trace.
 */
public interface SpanContext {
    /**
     * Adds a string attribute to the span.
     */
    void addAttribute(String key, String value);

    /**
     * Adds a numeric attribute to the span.
     */
    void addAttribute(String key, long value);

    /**
     * Adds a boolean attribute to the span.
     */
    void addAttribute(String key, boolean value);

    /**
     * Records an exception in the span.
     */
    void recordException(Throwable throwable);

    /**
     * Sets the status of the span.
     */
    void setStatus(SpanStatus status);

    /**
     * Ends the span.
     */
    void end();

    /**
     * Makes this span the current active span.
     * Returns an AutoCloseable that restores the previous context when closed.
     */
    AutoCloseable makeCurrent();

    enum SpanStatus {
        OK,
        ERROR,
    }
}
