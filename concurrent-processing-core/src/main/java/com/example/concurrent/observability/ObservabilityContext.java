package com.example.concurrent.observability;

import java.util.Objects;

/**
 * Context for observability integration (OpenTelemetry metrics and tracing).
 * Observability is opt-in and disabled by default.
 */
public final class ObservabilityContext {

    private final boolean enabled;
    private final MetricsCollector metricsCollector;
    private final TraceContextPropagator tracePropagator;

    private ObservabilityContext(
            boolean enabled,
            MetricsCollector metricsCollector,
            TraceContextPropagator tracePropagator) {
        this.enabled = enabled;
        this.metricsCollector = metricsCollector;
        this.tracePropagator = tracePropagator;
    }

    /**
     * Creates a disabled observability context (no metrics or tracing).
     */
    public static ObservabilityContext disabled() {
        return new ObservabilityContext(
                false,
                NoOpMetricsCollector.INSTANCE,
                NoOpTraceContextPropagator.INSTANCE);
    }

    /**
     * Creates an OpenTelemetry-enabled observability context.
     * Requires OpenTelemetry SDK to be available on the classpath.
     */
    public static ObservabilityContext openTelemetry() {
        try {
            // Use reflection to check if OpenTelemetry is available
            Class.forName("io.opentelemetry.api.GlobalOpenTelemetry");
            return new ObservabilityContext(
                    true,
                    OpenTelemetryMetricsCollector.create(),
                    OpenTelemetryTraceContextPropagator.create());
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(
                    "OpenTelemetry is not available on the classpath. " +
                            "Add io.opentelemetry:opentelemetry-api dependency or use disabled().",
                    e);
        }
    }

    /**
     * Creates a custom observability context.
     */
    public static ObservabilityContext custom(
            MetricsCollector metricsCollector,
            TraceContextPropagator tracePropagator) {
        return new ObservabilityContext(
                true,
                Objects.requireNonNull(metricsCollector),
                Objects.requireNonNull(tracePropagator));
    }

    public boolean isEnabled() {
        return enabled;
    }

    public MetricsCollector getMetricsCollector() {
        return metricsCollector;
    }

    public TraceContextPropagator getTracePropagator() {
        return tracePropagator;
    }

    /**
     * No-op metrics collector when observability is disabled.
     */
    private static class NoOpMetricsCollector implements MetricsCollector {

        static final NoOpMetricsCollector INSTANCE = new NoOpMetricsCollector();

        @Override
        public void recordRequestDuration(long durationMs) {
        }

        @Override
        public void recordPartitionDuration(long durationMs) {
        }

        @Override
        public void recordLineDuration(long durationMs) {
        }

        @Override
        public void recordLineProcessed(LineStatus status) {
        }

        @Override
        public void recordActiveConcurrency(int level, int count) {
        }

        @Override
        public void recordQueuedTasks(int count) {
        }
    }

    /**
     * No-op trace propagator when observability is disabled.
     */
    private static class NoOpTraceContextPropagator
            implements TraceContextPropagator {

        static final NoOpTraceContextPropagator INSTANCE = new NoOpTraceContextPropagator();

        @Override
        public SpanContext startRequestSpan(String requestId) {
            return NoOpSpanContext.INSTANCE;
        }

        @Override
        public SpanContext startPartitionSpan(
                SpanContext parent,
                String partitionKey) {
            return NoOpSpanContext.INSTANCE;
        }

        @Override
        public SpanContext startLineSpan(SpanContext parent, int lineIndex) {
            return NoOpSpanContext.INSTANCE;
        }
    }

    /**
     * No-op span context when observability is disabled.
     */
    private static class NoOpSpanContext implements SpanContext {

        static final NoOpSpanContext INSTANCE = new NoOpSpanContext();

        @Override
        public void addAttribute(String key, String value) {
        }

        @Override
        public void addAttribute(String key, long value) {
        }

        @Override
        public void addAttribute(String key, boolean value) {
        }

        @Override
        public void recordException(Throwable throwable) {
        }

        @Override
        public void setStatus(SpanStatus status) {
        }

        @Override
        public void end() {
        }

        @Override
        public AutoCloseable makeCurrent() {
            return () -> {
            };
        }
    }
}
