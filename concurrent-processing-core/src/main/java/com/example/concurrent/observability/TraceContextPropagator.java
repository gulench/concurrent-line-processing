package com.example.concurrent.observability;

/**
 * Interface for propagating trace context across processing stages.
 */
public interface TraceContextPropagator {
    /**
     * Starts a span for processing a request.
     */
    SpanContext startRequestSpan(String requestId);

    /**
     * Starts a span for processing a partition.
     */
    SpanContext startPartitionSpan(SpanContext parent, String partitionKey);

    /**
     * Starts a span for processing a line.
     */
    SpanContext startLineSpan(SpanContext parent, int lineIndex);
}
