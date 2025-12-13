package com.example.concurrent.observability;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongHistogram;
import io.opentelemetry.api.metrics.Meter;

/**
 * OpenTelemetry implementation of MetricsCollector.
 */
class OpenTelemetryMetricsCollector implements MetricsCollector {

    private static final String METER_NAME = "concurrent-processing";
    private static final AttributeKey<String> STATUS_KEY = AttributeKey.stringKey("status");
    private static final AttributeKey<String> LEVEL_KEY = AttributeKey.stringKey("level");

    private final LongHistogram requestDuration;
    private final LongHistogram partitionDuration;
    private final LongHistogram lineDuration;
    private final LongCounter linesProcessed;

    private OpenTelemetryMetricsCollector(Meter meter) {
        this.requestDuration = meter
                .histogramBuilder("concurrent_processing.request.duration")
                .setDescription("Duration of request processing in milliseconds")
                .setUnit("ms")
                .ofLongs()
                .build();

        this.partitionDuration = meter
                .histogramBuilder("concurrent_processing.partition.duration")
                .setDescription("Duration of partition processing in milliseconds")
                .setUnit("ms")
                .ofLongs()
                .build();

        this.lineDuration = meter
                .histogramBuilder("concurrent_processing.line.duration")
                .setDescription("Duration of line processing in milliseconds")
                .setUnit("ms")
                .ofLongs()
                .build();

        this.linesProcessed = meter
                .counterBuilder("concurrent_processing.lines.processed")
                .setDescription("Number of lines processed")
                .build();
    }

    static OpenTelemetryMetricsCollector create() {
        Meter meter = GlobalOpenTelemetry.getMeter(METER_NAME);
        return new OpenTelemetryMetricsCollector(meter);
    }

    @Override
    public void recordRequestDuration(long durationMs) {
        requestDuration.record(durationMs);
    }

    @Override
    public void recordPartitionDuration(long durationMs) {
        partitionDuration.record(durationMs);
    }

    @Override
    public void recordLineDuration(long durationMs) {
        lineDuration.record(durationMs);
    }

    @Override
    public void recordLineProcessed(LineStatus status) {
        Attributes attributes = Attributes.of(
                STATUS_KEY,
                status.name().toLowerCase());
        linesProcessed.add(1, attributes);
    }

    @Override
    public void recordActiveConcurrency(int level, int count) {
        // For gauges, we'd typically use an observable gauge
        // This is a simplified implementation
    }

    @Override
    public void recordQueuedTasks(int count) {
        // For gauges, we'd typically use an observable gauge
        // This is a simplified implementation
    }
}
