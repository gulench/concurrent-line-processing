package com.example.concurrent.spring;

import com.example.concurrent.config.BackpressureStrategy;
import com.example.concurrent.config.ErrorHandlingStrategy;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for concurrent processing.
 * Binds to application.yml/properties with prefix "concurrent-processing".
 */
@ConfigurationProperties(prefix = "concurrent-processing")
public class ConcurrentProcessorProperties {

    /**
     * Concurrency settings.
     */
    private Concurrency concurrency = new Concurrency();

    /**
     * Timeout for processing a request.
     */
    private Duration timeout = Duration.ofSeconds(30);

    /**
     * Whether timeout is enabled.
     */
    private boolean timeoutEnabled = true;

    /**
     * Error handling strategy.
     */
    private ErrorHandlingStrategy errorHandling = ErrorHandlingStrategy.CONTINUE;

    /**
     * Whether to use virtual threads (true) or platform threads (false).
     */
    private boolean useVirtualThreads = true;

    /**
     * Observability settings.
     */
    private Observability observability = new Observability();

    public static class Concurrency {

        /**
         * Maximum concurrent partitions across all requests (system-level).
         */
        private int systemLevel = 100;

        /**
         * Maximum concurrent partitions per request (request-level).
         */
        private int requestLevel = 10;

        /**
         * Backpressure strategy when limits are reached.
         */
        private BackpressureStrategy backpressure = BackpressureStrategy.BLOCK;

        public int getSystemLevel() {
            return systemLevel;
        }

        public void setSystemLevel(int systemLevel) {
            this.systemLevel = systemLevel;
        }

        public int getRequestLevel() {
            return requestLevel;
        }

        public void setRequestLevel(int requestLevel) {
            this.requestLevel = requestLevel;
        }

        public BackpressureStrategy getBackpressure() {
            return backpressure;
        }

        public void setBackpressure(BackpressureStrategy backpressure) {
            this.backpressure = backpressure;
        }
    }

    public static class Observability {

        /**
         * Whether to enable OpenTelemetry observability.
         */
        private boolean enabled = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }
    }

    public Concurrency getConcurrency() {
        return concurrency;
    }

    public void setConcurrency(Concurrency concurrency) {
        this.concurrency = concurrency;
    }

    public Duration getTimeout() {
        return timeout;
    }

    public void setTimeout(Duration timeout) {
        this.timeout = timeout;
    }

    public boolean isTimeoutEnabled() {
        return timeoutEnabled;
    }

    public void setTimeoutEnabled(boolean timeoutEnabled) {
        this.timeoutEnabled = timeoutEnabled;
    }

    public ErrorHandlingStrategy getErrorHandling() {
        return errorHandling;
    }

    public void setErrorHandling(ErrorHandlingStrategy errorHandling) {
        this.errorHandling = errorHandling;
    }

    public boolean isUseVirtualThreads() {
        return useVirtualThreads;
    }

    public void setUseVirtualThreads(boolean useVirtualThreads) {
        this.useVirtualThreads = useVirtualThreads;
    }

    public Observability getObservability() {
        return observability;
    }

    public void setObservability(Observability observability) {
        this.observability = observability;
    }
}
