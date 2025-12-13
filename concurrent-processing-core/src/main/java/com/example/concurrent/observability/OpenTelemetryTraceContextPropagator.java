package com.example.concurrent.observability;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;

/**
 * OpenTelemetry implementation of TraceContextPropagator.
 */
class OpenTelemetryTraceContextPropagator implements TraceContextPropagator {

    private static final String TRACER_NAME = "concurrent-processing";

    private final Tracer tracer;

    private OpenTelemetryTraceContextPropagator(Tracer tracer) {
        this.tracer = tracer;
    }

    static OpenTelemetryTraceContextPropagator create() {
        Tracer tracer = GlobalOpenTelemetry.getTracer(TRACER_NAME);
        return new OpenTelemetryTraceContextPropagator(tracer);
    }

    @Override
    public SpanContext startRequestSpan(String requestId) {
        Span span = tracer
                .spanBuilder("process_request")
                .setAttribute("request.id", requestId)
                .startSpan();
        return new OpenTelemetrySpanContext(span);
    }

    @Override
    public SpanContext startPartitionSpan(
            SpanContext parent,
            String partitionKey) {
        Context parentContext = ((OpenTelemetrySpanContext) parent).getContext();
        Span span = tracer
                .spanBuilder("process_partition")
                .setParent(parentContext)
                .setAttribute("partition.key", partitionKey)
                .startSpan();
        return new OpenTelemetrySpanContext(span);
    }

    @Override
    public SpanContext startLineSpan(SpanContext parent, int lineIndex) {
        Context parentContext = ((OpenTelemetrySpanContext) parent).getContext();
        Span span = tracer
                .spanBuilder("process_line")
                .setParent(parentContext)
                .setAttribute("line.index", lineIndex)
                .startSpan();
        return new OpenTelemetrySpanContext(span);
    }

    /**
     * OpenTelemetry implementation of SpanContext.
     */
    private static class OpenTelemetrySpanContext implements SpanContext {

        private final Span span;

        OpenTelemetrySpanContext(Span span) {
            this.span = span;
        }

        Context getContext() {
            return Context.current().with(span);
        }

        @Override
        public void addAttribute(String key, String value) {
            span.setAttribute(key, value);
        }

        @Override
        public void addAttribute(String key, long value) {
            span.setAttribute(key, value);
        }

        @Override
        public void addAttribute(String key, boolean value) {
            span.setAttribute(key, value);
        }

        @Override
        public void recordException(Throwable throwable) {
            span.recordException(throwable);
        }

        @Override
        public void setStatus(SpanStatus status) {
            span.setStatus(
                    status == SpanStatus.OK ? StatusCode.OK : StatusCode.ERROR);
        }

        @Override
        public void end() {
            span.end();
        }

        @Override
        public AutoCloseable makeCurrent() {
            Scope scope = span.makeCurrent();
            return scope::close;
        }
    }
}
