package com.example.concurrent.observability;

/**
 * Interface for collecting metrics during request processing.
 */
public interface MetricsCollector {
    /**
     * Records the total duration of processing a request.
     */
    void recordRequestDuration(long durationMs);

    /**
     * Records the duration of processing a single partition.
     */
    void recordPartitionDuration(long durationMs);

    /**
     * Records the duration of processing a single line.
     */
    void recordLineDuration(long durationMs);

    /**
     * Records a processed line with its status.
     */
    void recordLineProcessed(LineStatus status);

    /**
     * Records the current active concurrency at the specified level.
     */
    void recordActiveConcurrency(int level, int count);

    /**
     * Records the number of queued tasks.
     */
    void recordQueuedTasks(int count);

    enum LineStatus {
        SUCCESS,
        ERROR,
        TIMEOUT,
    }
}
