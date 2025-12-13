package com.example.concurrent.config;

import java.time.Duration;
import java.util.Objects;

/**
 * Concurrency configuration for the processing strategy.
 */
public final class ConcurrencyConfig {

    private final int systemLevel;
    private final int requestLevel;
    private final BackpressureStrategy backpressure;

    private ConcurrencyConfig(
            int systemLevel,
            int requestLevel,
            BackpressureStrategy backpressure) {
        if (systemLevel <= 0) {
            throw new IllegalArgumentException(
                    "System level concurrency must be positive");
        }
        if (requestLevel <= 0) {
            throw new IllegalArgumentException(
                    "Request level concurrency must be positive");
        }
        this.systemLevel = systemLevel;
        this.requestLevel = requestLevel;
        this.backpressure = Objects.requireNonNull(backpressure);
    }

    public static Builder builder() {
        return new Builder();
    }

    public int getSystemLevel() {
        return systemLevel;
    }

    public int getRequestLevel() {
        return requestLevel;
    }

    public BackpressureStrategy getBackpressure() {
        return backpressure;
    }

    public static class Builder {

        private int systemLevel = 100;
        private int requestLevel = 10;
        private BackpressureStrategy backpressure = BackpressureStrategy.BLOCK;

        public Builder systemLevel(int systemLevel) {
            this.systemLevel = systemLevel;
            return this;
        }

        public Builder requestLevel(int requestLevel) {
            this.requestLevel = requestLevel;
            return this;
        }

        public Builder backpressure(BackpressureStrategy backpressure) {
            this.backpressure = backpressure;
            return this;
        }

        public ConcurrencyConfig build() {
            return new ConcurrencyConfig(
                    systemLevel,
                    requestLevel,
                    backpressure);
        }
    }
}
