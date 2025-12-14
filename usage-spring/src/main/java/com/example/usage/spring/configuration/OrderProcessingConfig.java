package com.example.usage.spring.configuration;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeoutException;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.example.concurrent.api.ConcurrentProcessor;
import com.example.concurrent.api.ProcessingConfig;
import com.example.concurrent.config.ConcurrencyConfig;
import com.example.concurrent.config.ErrorHandlingStrategy;
import com.example.concurrent.config.TimeoutConfig;
import com.example.concurrent.observability.ObservabilityContext;
import com.example.usage.spring.domain.OrderLine;
import com.example.usage.spring.domain.OrderReplyLine;
import com.example.usage.spring.domain.OrderRequest;

@Configuration
public class OrderProcessingConfig {
    /**
     * Configure a processor as a Spring Bean.
     * The ThreadFactory, ConcurrencyConfig, TimeoutConfig, and ObservabilityContext
     * are auto-configured from application.yml and can be injected.
     */
    @Bean
    public ConcurrentProcessor<OrderRequest, OrderLine, OrderReplyLine> orderProcessor(
            ThreadFactory concurrentProcessorThreadFactory,
            ConcurrencyConfig concurrentProcessorConcurrencyConfig,
            TimeoutConfig concurrentProcessorTimeoutConfig,
            ObservabilityContext concurrentProcessorObservabilityContext) {

        ProcessingConfig<OrderRequest, OrderLine, OrderReplyLine> config =
                ProcessingConfig.<OrderRequest, OrderLine, OrderReplyLine>builder()
                        .linesExtractor(OrderRequest::getLines)
                        .partitionExtractor(OrderLine::getCustomerId)
                        .lineProcessor(this::processOrderLine)
                        .errorMapper(this::handleError)
                        // Use auto-configured beans
                        .concurrency(concurrentProcessorConcurrencyConfig)
                        .timeout(concurrentProcessorTimeoutConfig.getTimeout())
                        .errorHandling(ErrorHandlingStrategy.CONTINUE)
                        .threadFactory(concurrentProcessorThreadFactory)
                        .observability(concurrentProcessorObservabilityContext)
                        .build();

        return ConcurrentProcessor.create(config);
    }

    private OrderReplyLine processOrderLine(OrderLine line) {
        // Your business logic here
        // This method can call other Spring beans, use @Transactional, etc.
        return new OrderReplyLine(line.getLineId(), "SUCCESS", "Processed");
    }

    private OrderReplyLine handleError(OrderLine line, Throwable error) {
        String status = error instanceof TimeoutException ? "TIMEOUT" : "ERROR";
        return new OrderReplyLine(line.getLineId(), status, error.getMessage());
    }
}
