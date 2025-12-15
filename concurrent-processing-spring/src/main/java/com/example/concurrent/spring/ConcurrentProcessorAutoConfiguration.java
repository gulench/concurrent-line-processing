package com.example.concurrent.spring;

import com.example.concurrent.config.ConcurrencyConfig;
import com.example.concurrent.config.TimeoutConfig;
import com.example.concurrent.observability.ObservabilityContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.task.TaskDecorator;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;
import java.util.concurrent.ThreadFactory;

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
     * Provides an Executor bean based on configuration.
     * This Executor can be used with the concurrent processing library
     * and supports Spring's TaskDecorator for cross-cutting concerns.
     */
    @Bean
    @ConditionalOnMissingBean(name = "concurrentProcessorExecutor")
    public Executor concurrentProcessorExecutor(
            ConcurrentProcessorProperties properties,
            TaskDecorator taskDecorator) {

        if (properties.isUseVirtualThreads()) {
            log.info("Configuring virtual threads executor for concurrent processing");
            return createVirtualThreadExecutor(taskDecorator);
        } else {
            log.info("Configuring platform threads executor for concurrent processing");
            return createPlatformThreadExecutor(taskDecorator);
        }
    }

    /**
     * Provides a default TaskDecorator if not already configured.
     * This can be used to propagate MDC, security context, etc.
     */
    @Bean
    @ConditionalOnMissingBean
    public TaskDecorator concurrentProcessorTaskDecorator() {
        // Default no-op decorator
        // Users can override this bean to add custom decoration
        return runnable -> runnable;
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
                log.info("Enabling OpenTelemetry observability for concurrent processing");
                return ObservabilityContext.openTelemetry();
            } catch (IllegalStateException e) {
                log.warn("OpenTelemetry requested but not available, disabling observability", e);
                return ObservabilityContext.disabled();
            }
        } else {
            log.debug("Observability is disabled for concurrent processing");
            return ObservabilityContext.disabled();
        }
    }

    private Executor createVirtualThreadExecutor(TaskDecorator decorator) {
        ThreadFactory factory = Thread.ofVirtual()
                .name("concurrent-processor-", 0)
                .factory();

        // Wrap with decorator and ensure thread is started
        return command -> {
            Runnable decorated = decorator.decorate(command);
            factory.newThread(decorated).start();
        };
    }

    private Executor createPlatformThreadExecutor(TaskDecorator decorator) {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(10);
        executor.setMaxPoolSize(100);
        executor.setQueueCapacity(1000);
        executor.setThreadNamePrefix("concurrent-processor-");
        executor.setTaskDecorator(decorator);
        executor.initialize();
        return executor;
    }
}
