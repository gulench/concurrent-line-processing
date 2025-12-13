package com.example.concurrent.spring;

import com.example.concurrent.config.ConcurrencyConfig;
import com.example.concurrent.config.TimeoutConfig;
import com.example.concurrent.observability.ObservabilityContext;
import java.util.concurrent.ThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configuration for concurrent processing in Spring Boot.
 */
@AutoConfiguration
@ConditionalOnClass(name = "com.example.concurrent.api.ConcurrentProcessor")
@EnableConfigurationProperties(ConcurrentProcessorProperties.class)
public class ConcurrentProcessorAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(
            ConcurrentProcessorAutoConfiguration.class);

    /**
     * Provides a ThreadFactory bean based on configuration.
     */
    @Bean
    @ConditionalOnMissingBean
    public ThreadFactory concurrentProcessorThreadFactory(
            ConcurrentProcessorProperties properties) {
        if (properties.isUseVirtualThreads()) {
            log.info("Configuring virtual threads for concurrent processing");
            return Thread.ofVirtual()
                    .name("concurrent-processor-", 0)
                    .factory();
        } else {
            log.info("Configuring platform threads for concurrent processing");
            return Thread.ofPlatform()
                    .name("concurrent-processor-", 0)
                    .factory();
        }
    }

    /**
     * Provides a ConcurrencyConfig bean based on configuration.
     */
    @Bean
    @ConditionalOnMissingBean
    public ConcurrencyConfig concurrentProcessorConcurrencyConfig(
            ConcurrentProcessorProperties properties) {
        return ConcurrencyConfig.builder()
                .systemLevel(properties.getConcurrency().getSystemLevel())
                .requestLevel(properties.getConcurrency().getRequestLevel())
                .backpressure(properties.getConcurrency().getBackpressure())
                .build();
    }

    /**
     * Provides a TimeoutConfig bean based on configuration.
     */
    @Bean
    @ConditionalOnMissingBean
    public TimeoutConfig concurrentProcessorTimeoutConfig(
            ConcurrentProcessorProperties properties) {
        if (properties.isTimeoutEnabled()) {
            return TimeoutConfig.of(properties.getTimeout());
        } else {
            return TimeoutConfig.disabled();
        }
    }

    /**
     * Provides an ObservabilityContext bean based on configuration.
     */
    @Bean
    @ConditionalOnMissingBean
    public ObservabilityContext concurrentProcessorObservabilityContext(
            ConcurrentProcessorProperties properties) {
        if (properties.getObservability().isEnabled()) {
            try {
                log.info(
                        "Enabling OpenTelemetry observability for concurrent processing");
                return ObservabilityContext.openTelemetry();
            } catch (IllegalStateException e) {
                log.warn(
                        "OpenTelemetry requested but not available, disabling observability",
                        e);
                return ObservabilityContext.disabled();
            }
        } else {
            log.debug("Observability is disabled for concurrent processing");
            return ObservabilityContext.disabled();
        }
    }
}
