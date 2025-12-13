package com.example.concurrent.api;

import com.example.concurrent.executor.BoundedExecutorService;
import com.example.concurrent.observability.MetricsCollector;
import com.example.concurrent.observability.SpanContext;
import com.example.concurrent.observability.TraceContextPropagator;
import com.example.concurrent.partition.PartitionCoordinator;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main entry point for concurrent request processing.
 * Processes requests by partitioning lines and executing partitions
 * concurrently
 * while maintaining sequential processing within each partition.
 *
 * @param <Req>     the request type
 * @param <ReqLine> the request line type
 * @param <RepLine> the reply line type
 */
public class ConcurrentProcessor<Req, ReqLine, RepLine> {

    private static final Logger log = LoggerFactory.getLogger(
            ConcurrentProcessor.class);

    private final ProcessingConfig<Req, ReqLine, RepLine> config;
    private final BoundedExecutorService executor;
    private final PartitionCoordinator<ReqLine, RepLine> coordinator;

    private ConcurrentProcessor(
            ProcessingConfig<Req, ReqLine, RepLine> config) {
        this.config = config;
        this.executor = new BoundedExecutorService(
                config.getThreadFactory(),
                config.getConcurrency().getSystemLevel(),
                config.getConcurrency().getBackpressure());
        this.coordinator = new PartitionCoordinator<>(config, executor);
    }

    /**
     * Creates a new ConcurrentProcessor with the given configuration.
     */
    public static <Req, ReqLine, RepLine> ConcurrentProcessor<Req, ReqLine, RepLine> create(
            ProcessingConfig<Req, ReqLine, RepLine> config) {
        return new ConcurrentProcessor<>(config);
    }

    /**
     * Processes the given request and returns a result containing reply lines.
     * The reply lines are in the same order as the request lines.
     *
     * @param request the request to process
     * @return processing result with reply lines and metrics
     */
    public ProcessingResult<RepLine> process(Req request) {
        String requestId = generateRequestId();
        long startTime = System.currentTimeMillis();

        log.debug("Starting processing for request {}", requestId);

        // Extract lines from request
        List<ReqLine> requestLines = extractLines(request);

        if (requestLines.isEmpty()) {
            log.debug("Request {} has no lines to process", requestId);
            return createEmptyResult(Duration.ZERO);
        }

        // Start observability
        TraceContextPropagator tracePropagator = config
                .getObservability()
                .getTracePropagator();
        MetricsCollector metrics = config
                .getObservability()
                .getMetricsCollector();
        SpanContext requestSpan = tracePropagator.startRequestSpan(requestId);

        try (AutoCloseable scope = requestSpan.makeCurrent()) {
            requestSpan.addAttribute("request.id", requestId);
            requestSpan.addAttribute("request.lines", requestLines.size());

            // Process partitions
            List<RepLine> replyLines = coordinator.processPartitions(
                    requestLines,
                    requestSpan);

            // Calculate metrics
            Duration duration = Duration.ofMillis(
                    System.currentTimeMillis() - startTime);
            ProcessingResult.ProcessingMetrics processingMetrics = calculateMetrics(
                    requestLines.size(),
                    replyLines.size(),
                    duration);

            metrics.recordRequestDuration(duration.toMillis());
            requestSpan.setStatus(SpanContext.SpanStatus.OK);

            /*
             * TODO: This is not correct; presence of the same number of lines in the
             * request and reply does not mean every line was successfully processed
             */
            boolean allSuccessful = replyLines.size() == requestLines.size();
            log.debug(
                    "Completed processing for request {} in {}ms",
                    requestId,
                    duration.toMillis());

            return allSuccessful
                    ? ProcessingResult.success(replyLines, processingMetrics)
                    : ProcessingResult.partial(
                            replyLines,
                            processingMetrics,
                            false);
        } catch (TimeoutException e) {
            log.warn("Request {} timed out", requestId, e);
            requestSpan.recordException(e);
            requestSpan.setStatus(SpanContext.SpanStatus.ERROR);

            // Return partial results with timeout flag
            Duration duration = Duration.ofMillis(
                    System.currentTimeMillis() - startTime);
            ProcessingResult.ProcessingMetrics processingMetrics = calculateMetrics(requestLines.size(), 0, duration);

            return ProcessingResult.partial(List.of(), processingMetrics, true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Request {} was interrupted", requestId, e);
            requestSpan.recordException(e);
            requestSpan.setStatus(SpanContext.SpanStatus.ERROR);

            Duration duration = Duration.ofMillis(
                    System.currentTimeMillis() - startTime);
            ProcessingResult.ProcessingMetrics processingMetrics = calculateMetrics(requestLines.size(), 0, duration);

            return ProcessingResult.partial(
                    List.of(),
                    processingMetrics,
                    false);
        } catch (Exception e) {
            log.error("Unexpected error processing request {}", requestId, e);
            requestSpan.recordException(e);
            requestSpan.setStatus(SpanContext.SpanStatus.ERROR);
            throw new ProcessingException("Failed to process request", e);
        } finally {
            requestSpan.end();
        }
    }

    /**
     * Shuts down the processor gracefully.
     * Waits for currently executing tasks to complete.
     */
    public void shutdown() {
        log.info("Shutting down ConcurrentProcessor");
        executor.shutdown();
    }

    /**
     * Attempts to stop all actively executing tasks.
     */
    public void shutdownNow() {
        log.info("Force shutting down ConcurrentProcessor");
        executor.shutdownNow();
    }

    private List<ReqLine> extractLines(Req request) {
        Iterable<ReqLine> lines = config.getLinesExtractor().apply(request);
        List<ReqLine> lineList = new ArrayList<>();
        lines.forEach(lineList::add);
        return lineList;
    }

    private String generateRequestId() {
        return UUID.randomUUID().toString();
    }

    private ProcessingResult<RepLine> createEmptyResult(Duration duration) {
        ProcessingResult.ProcessingMetrics metrics = new ProcessingResult.ProcessingMetrics(0, 0, 0, 0, 0, duration);
        return ProcessingResult.success(List.of(), metrics);
    }

    private ProcessingResult.ProcessingMetrics calculateMetrics(
            int totalLines,
            int processedLines,
            Duration duration) {
        int successfulLines = processedLines;
        int failedLines = 0; // Would need more tracking for accurate count
        int timedOutLines = totalLines - processedLines;
        int partitions = 0; // Would need tracking

        return new ProcessingResult.ProcessingMetrics(
                totalLines,
                successfulLines,
                failedLines,
                timedOutLines,
                partitions,
                duration);
    }

    /**
     * Exception thrown when processing fails unexpectedly.
     */
    public static class ProcessingException extends RuntimeException {

        public ProcessingException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
