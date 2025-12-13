package com.example.concurrent.config;

import java.time.Duration;
import java.util.Objects;

/**
 * Timeout configuration for request processing.
 */
public final class TimeoutConfig {

    private final Duration timeout;
    private final boolean enabled;

    private TimeoutConfig(Duration timeout, boolean enabled) {
        this.timeout = Objects.requireNonNull(timeout);
        this.enabled = enabled;
        if (enabled && timeout.isNegative()) {
            throw new IllegalArgumentException("Timeout must be non-negative");
        }
    }

    public static TimeoutConfig of(Duration timeout) {
        return new TimeoutConfig(timeout, true);
    }

    public static TimeoutConfig disabled() {
        return new TimeoutConfig(Duration.ZERO, false);
    }

    public Duration getTimeout() {
        return timeout;
    }

    public boolean isEnabled() {
        return enabled;
    }
}
