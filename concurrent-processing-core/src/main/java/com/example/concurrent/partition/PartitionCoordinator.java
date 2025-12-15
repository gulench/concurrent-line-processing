package com.example.concurrent.partition;

import com.example.concurrent.api.PartitionKey;
import com.example.concurrent.api.ProcessingConfig;
import com.example.concurrent.executor.BoundedExecutorService;
import com.example.concurrent.observability.SpanContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

/**
 * Coordinates the concurrent execution of multiple partitions using
 * CompletableFuture
 * for race-free timeout handling and partial result collection.
 *
 * @param <ReqLine> the request line type
 * @param <RepLine> the reply line type
 */
public class PartitionCoordinator<ReqLine, RepLine> {

    private static final Logger log = LoggerFactory.getLogger(PartitionCoordinator.class);

    private final ProcessingConfig<?, ReqLine, RepLine> config;
    private final BoundedExecutorService executor;

    public PartitionCoordinator(ProcessingConfig<?, ReqLine, RepLine> config,
            BoundedExecutorService executor) {
        this.config = config;
        this.executor = executor;
    }

    /**
     * Partitions the lines and processes them concurrently.
     * Returns results in the original line order.
     * On timeout, returns partial results with timeout entries for incomplete
     * lines.
     */
    public PartitionProcessingResult<RepLine> processPartitions(
            List<ReqLine> lines, SpanContext requestSpan) {

        if (lines.isEmpty()) {
            return new PartitionProcessingResult<>(List.of(), false);
        }

        // Partition lines by their partition key
        Map<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> partitions = partitionLines(lines);

        log.debug("Processing {} lines across {} partitions", lines.size(), partitions.size());

        // Create a semaphore for request-level concurrency
        Semaphore requestSemaphore = new Semaphore(
                config.getConcurrency().getRequestLevel(),
                true);

        // Submit all partitions and get CompletableFutures
        List<CompletableFuture<List<PartitionExecutor.IndexedResult<RepLine>>>> futures = submitPartitions(partitions,
                requestSemaphore, requestSpan);

        // Wait for completion with timeout
        return awaitResults(futures, lines);
    }

    private Map<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> partitionLines(
            List<ReqLine> lines) {

        Map<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> partitions = new LinkedHashMap<>();

        for (int i = 0; i < lines.size(); i++) {
            ReqLine line = lines.get(i);
            Object partitionValue = config.getPartitionExtractor().apply(line);
            PartitionKey key = PartitionKey.of(partitionValue);

            partitions.computeIfAbsent(key, k -> new ArrayList<>())
                    .add(new PartitionExecutor.IndexedLine<>(i, line));
        }

        return partitions;
    }

    private List<CompletableFuture<List<PartitionExecutor.IndexedResult<RepLine>>>> submitPartitions(
            Map<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> partitions,
            Semaphore requestSemaphore,
            SpanContext requestSpan) {

        List<CompletableFuture<List<PartitionExecutor.IndexedResult<RepLine>>>> futures = new ArrayList<>();

        for (Map.Entry<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> entry : partitions.entrySet()) {

            PartitionKey key = entry.getKey();
            List<PartitionExecutor.IndexedLine<ReqLine>> partitionLines = entry.getValue();

            PartitionExecutor<ReqLine, RepLine> partitionExecutor = new PartitionExecutor<>(
                    key, partitionLines, config, requestSpan);

            // Submit as CompletableFuture for better timeout handling
            CompletableFuture<List<PartitionExecutor.IndexedResult<RepLine>>> future = executor
                    .submitAsync(partitionExecutor::process, requestSemaphore);

            futures.add(future);
        }

        return futures;
    }

    /**
     * Await results with proper timeout handling using CompletableFuture.
     * Returns partial results if timeout occurs.
     */
    private PartitionProcessingResult<RepLine> awaitResults(
            List<CompletableFuture<List<PartitionExecutor.IndexedResult<RepLine>>>> futures,
            List<ReqLine> originalLines) {

        // Combine all futures into one
        CompletableFuture<Void> allFutures = CompletableFuture.allOf(
                futures.toArray(new CompletableFuture[0]));

        // Apply timeout if configured
        CompletableFuture<Void> withTimeout;
        if (config.getTimeout().isEnabled()) {
            long timeoutMs = config.getTimeout().getTimeout().toMillis();
            withTimeout = allFutures.orTimeout(timeoutMs, TimeUnit.MILLISECONDS);
        } else {
            withTimeout = allFutures;
        }

        try {
            // Wait for all to complete or timeout
            withTimeout.join();

            // All completed successfully
            List<PartitionExecutor.IndexedResult<RepLine>> results = collectAllResults(futures);
            log.debug("All {} partitions completed successfully", futures.size());

            return new PartitionProcessingResult<>(results, false);

        } catch (CompletionException e) {
            Throwable cause = e.getCause();

            if (cause instanceof TimeoutException) {
                log.warn("Request timed out, collecting partial results and cancelling remaining");
                return handleTimeout(futures, originalLines);
            } else {
                log.error("Unexpected error during partition processing", cause);
                // Collect whatever completed successfully
                List<PartitionExecutor.IndexedResult<RepLine>> partial = collectCompletedResults(futures);

                // Fill remaining with errors
                List<PartitionExecutor.IndexedResult<RepLine>> allResults = fillMissingWithError(partial, originalLines,
                        cause);

                return new PartitionProcessingResult<>(allResults, false);
            }
        }
    }

    /**
     * Handle timeout by collecting completed results and filling missing with
     * timeout results.
     */
    private PartitionProcessingResult<RepLine> handleTimeout(
            List<CompletableFuture<List<PartitionExecutor.IndexedResult<RepLine>>>> futures,
            List<ReqLine> originalLines) {

        // Cancel all incomplete futures
        int cancelledCount = cancelIncompleteFutures(futures);
        log.debug("Cancelled {} incomplete partition futures", cancelledCount);

        // Collect results from completed partitions
        List<PartitionExecutor.IndexedResult<RepLine>> completedResults = collectCompletedResults(futures);

        log.info("Collected {} results from completed partitions before timeout",
                completedResults.size());

        // Fill in timeout results for lines that weren't processed
        TimeoutException timeoutEx = new TimeoutException("Processing timed out");
        List<PartitionExecutor.IndexedResult<RepLine>> allResults = fillMissingWithTimeout(completedResults,
                originalLines, timeoutEx);

        return new PartitionProcessingResult<>(allResults, true);
    }

    /**
     * Collect results from all completed futures.
     */
    private List<PartitionExecutor.IndexedResult<RepLine>> collectAllResults(
            List<CompletableFuture<List<PartitionExecutor.IndexedResult<RepLine>>>> futures) {

        return futures.stream()
                .map(CompletableFuture::join)
                .flatMap(List::stream)
                .sorted(Comparator.comparingInt(PartitionExecutor.IndexedResult::index))
                .collect(Collectors.toList());
    }

    /**
     * Collect only from futures that have completed successfully.
     */
    private List<PartitionExecutor.IndexedResult<RepLine>> collectCompletedResults(
            List<CompletableFuture<List<PartitionExecutor.IndexedResult<RepLine>>>> futures) {

        return futures.stream()
                .filter(CompletableFuture::isDone)
                .filter(f -> !f.isCompletedExceptionally() && !f.isCancelled())
                .map(CompletableFuture::join)
                .flatMap(List::stream)
                .sorted(Comparator.comparingInt(PartitionExecutor.IndexedResult::index))
                .collect(Collectors.toList());
    }

    /**
     * Cancel futures that haven't completed yet.
     */
    private int cancelIncompleteFutures(
            List<CompletableFuture<List<PartitionExecutor.IndexedResult<RepLine>>>> futures) {

        int cancelledCount = 0;
        for (CompletableFuture<?> future : futures) {
            if (!future.isDone()) {
                future.cancel(true);
                cancelledCount++;
            }
        }
        return cancelledCount;
    }

    /**
     * Fill in timeout results for lines that weren't processed.
     */
    private List<PartitionExecutor.IndexedResult<RepLine>> fillMissingWithTimeout(
            List<PartitionExecutor.IndexedResult<RepLine>> completedResults,
            List<ReqLine> originalLines,
            TimeoutException timeoutEx) {

        return fillMissing(completedResults, originalLines, timeoutEx, true);
    }

    /**
     * Fill in error results for lines that weren't processed.
     */
    private List<PartitionExecutor.IndexedResult<RepLine>> fillMissingWithError(
            List<PartitionExecutor.IndexedResult<RepLine>> completedResults,
            List<ReqLine> originalLines,
            Throwable error) {

        return fillMissing(completedResults, originalLines, error, false);
    }

    /**
     * Fill in missing results for lines that weren't processed.
     */
    private List<PartitionExecutor.IndexedResult<RepLine>> fillMissing(
            List<PartitionExecutor.IndexedResult<RepLine>> completedResults,
            List<ReqLine> originalLines,
            Throwable error,
            boolean isTimeout) {

        // Build set of completed indices
        Set<Integer> completedIndices = completedResults.stream()
                .map(PartitionExecutor.IndexedResult::index)
                .collect(Collectors.toSet());

        // Start with completed results
        List<PartitionExecutor.IndexedResult<RepLine>> allResults = new ArrayList<>(completedResults);

        // Add results for missing lines
        for (int i = 0; i < originalLines.size(); i++) {
            if (!completedIndices.contains(i)) {
                ReqLine line = originalLines.get(i);
                RepLine errorReply = config.getErrorMapper().apply(line, error);

                PartitionExecutor.IndexedResult<RepLine> result = isTimeout
                        ? PartitionExecutor.IndexedResult.timeout(i, errorReply)
                        : PartitionExecutor.IndexedResult.failure(i, errorReply, error);

                allResults.add(result);
            }
        }

        // Sort by index to maintain order
        allResults.sort(Comparator.comparingInt(PartitionExecutor.IndexedResult::index));

        return allResults;
    }

    /**
     * Result of partition processing including timeout status.
     */
    public static class PartitionProcessingResult<RepLine> {
        private final List<PartitionExecutor.IndexedResult<RepLine>> results;
        private final boolean timedOut;

        public PartitionProcessingResult(
                List<PartitionExecutor.IndexedResult<RepLine>> results,
                boolean timedOut) {
            this.results = results;
            this.timedOut = timedOut;
        }

        public List<PartitionExecutor.IndexedResult<RepLine>> getResults() {
            return results;
        }

        public boolean isTimedOut() {
            return timedOut;
        }
    }
}
