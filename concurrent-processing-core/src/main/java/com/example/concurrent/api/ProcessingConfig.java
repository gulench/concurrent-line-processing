package com.example.concurrent.api;

import com.example.concurrent.config.BackpressureStrategy;
import com.example.concurrent.config.ConcurrencyConfig;
import com.example.concurrent.config.ErrorHandlingStrategy;
import com.example.concurrent.config.TimeoutConfig;
import com.example.concurrent.observability.ObservabilityContext;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadFactory;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Complete configuration for the concurrent processing strategy.
 *
 * @param <Req>     the request type
 * @param <ReqLine> the request line type
 * @param <RepLine> the reply line type
 */
public final class ProcessingConfig<Req, ReqLine, RepLine> {

    private final Function<Req, ? extends Iterable<ReqLine>> linesExtractor;
    private final Function<ReqLine, ?> partitionExtractor;
    private final Function<ReqLine, RepLine> lineProcessor;
    private final BiFunction<ReqLine, Throwable, RepLine> errorMapper;
    private final ConcurrencyConfig concurrency;
    private final TimeoutConfig timeout;
    private final ErrorHandlingStrategy errorHandling;
    private final Executor executor;
    private final ObservabilityContext observability;

    private ProcessingConfig(Builder<Req, ReqLine, RepLine> builder) {
        this.linesExtractor = Objects.requireNonNull(builder.linesExtractor,
                "Lines extractor is required");
        this.partitionExtractor = Objects.requireNonNull(builder.partitionExtractor,
                "Partition extractor is required");
        this.lineProcessor = Objects.requireNonNull(builder.lineProcessor,
                "Line processor is required");
        this.errorMapper = Objects.requireNonNull(builder.errorMapper,
                "Error mapper is required");
        this.concurrency = Objects.requireNonNull(builder.concurrency,
                "Concurrency config is required");
        this.timeout = Objects.requireNonNull(builder.timeout,
                "Timeout config is required");
        this.errorHandling = Objects.requireNonNull(builder.errorHandling,
                "Error handling strategy is required");
        this.executor = Objects.requireNonNull(builder.executor,
                "Executor is required");
        this.observability = Objects.requireNonNull(builder.observability,
                "Observability context is required");
    }

    public static <Req, ReqLine, RepLine> Builder<Req, ReqLine, RepLine> builder() {
        return new Builder<>();
    }

    // Getters
    public Function<Req, ? extends Iterable<ReqLine>> getLinesExtractor() {
        return linesExtractor;
    }

    public Function<ReqLine, ?> getPartitionExtractor() {
        return partitionExtractor;
    }

    public Function<ReqLine, RepLine> getLineProcessor() {
        return lineProcessor;
    }

    public BiFunction<ReqLine, Throwable, RepLine> getErrorMapper() {
        return errorMapper;
    }

    public ConcurrencyConfig getConcurrency() {
        return concurrency;
    }

    public TimeoutConfig getTimeout() {
        return timeout;
    }

    public ErrorHandlingStrategy getErrorHandling() {
        return errorHandling;
    }

    public Executor getExecutor() {
        return executor;
    }

    public ObservabilityContext getObservability() {
        return observability;
    }

    public static class Builder<Req, ReqLine, RepLine> {
        private Function<Req, ? extends Iterable<ReqLine>> linesExtractor;
        private Function<ReqLine, ?> partitionExtractor;
        private Function<ReqLine, RepLine> lineProcessor;
        private BiFunction<ReqLine, Throwable, RepLine> errorMapper;
        private ConcurrencyConfig concurrency = ConcurrencyConfig.builder().build();
        private TimeoutConfig timeout = TimeoutConfig.of(Duration.ofSeconds(30));
        private ErrorHandlingStrategy errorHandling = ErrorHandlingStrategy.CONTINUE;
        private Executor executor = createDefaultExecutor();
        private ObservabilityContext observability = ObservabilityContext.disabled();

        private static Executor createDefaultExecutor() {
            // Create a proper virtual thread executor that starts threads
            ThreadFactory factory = Thread.ofVirtual().factory();
            return command -> factory.newThread(command).start();
        }

        /**
         * Sets the function to extract lines from the request.
         */
        public Builder<Req, ReqLine, RepLine> linesExtractor(
                Function<Req, ? extends Iterable<ReqLine>> extractor) {
            this.linesExtractor = extractor;
            return this;
        }

        /**
         * Sets the function to extract partition key from a line.
         * Lines with the same partition key will be processed sequentially.
         * If this function returns null for a line, it will be assigned to the DEFAULT
         * partition.
         */
        public Builder<Req, ReqLine, RepLine> partitionExtractor(
                Function<ReqLine, ?> extractor) {
            this.partitionExtractor = extractor;
            return this;
        }

        /**
         * Sets the function to process a single line.
         * This function should be thread-safe as it will be called concurrently
         * for lines in different partitions.
         */
        public Builder<Req, ReqLine, RepLine> lineProcessor(
                Function<ReqLine, RepLine> processor) {
            this.lineProcessor = processor;
            return this;
        }

        /**
         * Sets the function to map a failed line to a reply line.
         * This function receives the original request line and the exception that
         * occurred.
         */
        public Builder<Req, ReqLine, RepLine> errorMapper(
                BiFunction<ReqLine, Throwable, RepLine> mapper) {
            this.errorMapper = mapper;
            return this;
        }

        /**
         * Sets the concurrency configuration.
         */
        public Builder<Req, ReqLine, RepLine> concurrency(ConcurrencyConfig config) {
            this.concurrency = config;
            return this;
        }

        /**
         * Sets the timeout for processing the entire request.
         */
        public Builder<Req, ReqLine, RepLine> timeout(Duration timeout) {
            this.timeout = TimeoutConfig.of(timeout);
            return this;
        }

        /**
         * Disables timeout.
         */
        public Builder<Req, ReqLine, RepLine> noTimeout() {
            this.timeout = TimeoutConfig.disabled();
            return this;
        }

        /**
         * Sets the error handling strategy.
         */
        public Builder<Req, ReqLine, RepLine> errorHandling(ErrorHandlingStrategy strategy) {
            this.errorHandling = strategy;
            return this;
        }

        /**
         * Sets the thread factory to use for creating worker threads.
         * Defaults to virtual threads (Thread.ofVirtual().factory()).
         *
         * @deprecated Use {@link #executor(Executor)} instead for better Spring
         *             integration.
         */
        @Deprecated(since = "1.0", forRemoval = false)
        public Builder<Req, ReqLine, RepLine> threadFactory(ThreadFactory factory) {
            this.executor = command -> factory.newThread(command).start();
            return this;
        }

        /**
         * Sets the executor to use for executing tasks.
         * This can be a Spring TaskExecutor for TaskDecorator support,
         * or any standard Java Executor.
         *
         * Defaults to virtual threads executor.
         */
        public Builder<Req, ReqLine, RepLine> executor(Executor executor) {
            this.executor = executor;
            return this;
        }

        /**
         * Sets the observability context for metrics and tracing.
         * Observability is disabled by default.
         */
        public Builder<Req, ReqLine, RepLine> observability(ObservabilityContext context) {
            this.observability = context;
            return this;
        }

        /**
         * Convenience method to configure sequential processing (no concurrency).
         */
        public Builder<Req, ReqLine, RepLine> sequential() {
            this.concurrency = ConcurrencyConfig.builder()
                    .systemLevel(1)
                    .requestLevel(1)
                    .build();
            return this;
        }

        public ProcessingConfig<Req, ReqLine, RepLine> build() {
            return new ProcessingConfig<>(this);
        }
    }
}
