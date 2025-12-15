package com.example.concurrent.api;

import com.example.concurrent.executor.BoundedExecutorService;
import com.example.concurrent.observability.MetricsCollector;
import com.example.concurrent.observability.SpanContext;
import com.example.concurrent.observability.TraceContextPropagator;
import com.example.concurrent.partition.PartitionCoordinator;
import com.example.concurrent.partition.PartitionExecutor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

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

    private static final Logger log = LoggerFactory.getLogger(ConcurrentProcessor.class);

    private final ProcessingConfig<Req, ReqLine, RepLine> config;
    private final BoundedExecutorService executor;
    private final PartitionCoordinator<ReqLine, RepLine> coordinator;

    private ConcurrentProcessor(ProcessingConfig<Req, ReqLine, RepLine> config) {
        this.config = config;
        this.executor = new BoundedExecutorService(
                config.getExecutor(),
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
        TraceContextPropagator tracePropagator = config.getObservability().getTracePropagator();
        MetricsCollector metrics = config.getObservability().getMetricsCollector();
        SpanContext requestSpan = tracePropagator.startRequestSpan(requestId);

        try (AutoCloseable scope = requestSpan.makeCurrent()) {
            requestSpan.addAttribute("request.id", requestId);
            requestSpan.addAttribute("request.lines", requestLines.size());

            // Process partitions (returns partial results on timeout)
            PartitionCoordinator.PartitionProcessingResult<RepLine> processingResult = coordinator
                    .processPartitions(requestLines, requestSpan);

            List<PartitionExecutor.IndexedResult<RepLine>> results = processingResult.getResults();

            // Extract reply lines and calculate success metrics
            List<RepLine> replyLines = results.stream()
                    // CHECK: Sort results by original index and extract reply lines
                    .sorted(Comparator.comparingInt(PartitionExecutor.IndexedResult::index))
                    .map(PartitionExecutor.IndexedResult::reply)
                    .toList();

            int successCount = (int) results.stream()
                    .filter(PartitionExecutor.IndexedResult::isSuccess)
                    .count();
            int failedCount = (int) results.stream()
                    .filter(r -> !r.isSuccess() && !r.isTimeout())
                    .count();
            int timedOutCount = (int) results.stream()
                    .filter(PartitionExecutor.IndexedResult::isTimeout)
                    .count();

            // Calculate metrics
            Duration duration = Duration.ofMillis(System.currentTimeMillis() - startTime);
            ProcessingResult.ProcessingMetrics processingMetrics = new ProcessingResult.ProcessingMetrics(
                    requestLines.size(),
                    successCount,
                    failedCount,
                    timedOutCount,
                    0, // partition count - would need tracking
                    duration);

            metrics.recordRequestDuration(duration.toMillis());

            boolean allSuccessful = successCount == requestLines.size();
            boolean timedOut = processingResult.isTimedOut();

            if (allSuccessful) {
                requestSpan.setStatus(SpanContext.SpanStatus.OK);
                log.debug("Completed processing for request {} in {}ms (all successful)",
                        requestId, duration.toMillis());
                return ProcessingResult.success(replyLines, processingMetrics);
            } else {
                requestSpan.setStatus(SpanContext.SpanStatus.ERROR);
                log.debug("Completed processing for request {} in {}ms (success: {}/{}, timedOut: {})",
                        requestId, duration.toMillis(), successCount, requestLines.size(), timedOut);
                return ProcessingResult.partial(replyLines, processingMetrics, timedOut);
            }

        } catch (Exception e) {
            log.error("Unexpected error processing request {}", requestId, e);
            requestSpan.recordException(e);
            requestSpan.setStatus(SpanContext.SpanStatus.ERROR);

            Duration duration = Duration.ofMillis(System.currentTimeMillis() - startTime);

            // Create error results for all lines
            List<RepLine> errorReplies = requestLines.stream()
                    .map(line -> config.getErrorMapper().apply(line, e))
                    .toList();

            ProcessingResult.ProcessingMetrics processingMetrics = new ProcessingResult.ProcessingMetrics(
                    requestLines.size(),
                    0,
                    requestLines.size(),
                    0,
                    0,
                    duration);

            return ProcessingResult.partial(errorReplies, processingMetrics, false);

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

    /**
     * Exception thrown when processing fails unexpectedly.
     */
    public static class ProcessingException extends RuntimeException {
        public ProcessingException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
