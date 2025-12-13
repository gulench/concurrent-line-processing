package com.example.concurrent.config;

/**
 * Strategy for handling backpressure when concurrency limits are reached.
 */
public enum BackpressureStrategy {
    /**
     * Block the calling thread until capacity becomes available.
     */
    BLOCK,

    /**
     * Reject the request immediately by throwing a RejectedExecutionException.
     */
    REJECT,

    /**
     * Block with timeout, then reject if capacity doesn't become available.
     */
    TIMEOUT,
}
