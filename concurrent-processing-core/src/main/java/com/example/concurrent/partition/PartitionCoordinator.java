package com.example.concurrent.partition;

import com.example.concurrent.api.PartitionKey;
import com.example.concurrent.api.ProcessingConfig;
import com.example.concurrent.executor.BoundedExecutorService;
import com.example.concurrent.observability.SpanContext;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Coordinates the concurrent execution of multiple partitions.
 *
 * @param <ReqLine> the request line type
 * @param <RepLine> the reply line type
 */
public class PartitionCoordinator<ReqLine, RepLine> {

    private static final Logger log = LoggerFactory.getLogger(
            PartitionCoordinator.class);

    private final ProcessingConfig<?, ReqLine, RepLine> config;
    private final BoundedExecutorService executor;

    public PartitionCoordinator(
            ProcessingConfig<?, ReqLine, RepLine> config,
            BoundedExecutorService executor) {
        this.config = config;
        this.executor = executor;
    }

    /**
     * Partitions the lines and processes them concurrently.
     * Returns results in the original line order.
     */
    public List<RepLine> processPartitions(
            List<ReqLine> lines,
            SpanContext requestSpan) throws InterruptedException, TimeoutException {
        if (lines.isEmpty()) {
            return List.of();
        }

        // Partition lines by their partition key
        Map<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> partitions = partitionLines(lines);

        log.debug(
                "Processing {} lines across {} partitions",
                lines.size(),
                partitions.size());

        // Create a semaphore for request-level concurrency
        Semaphore requestSemaphore = new Semaphore(
                config.getConcurrency().getRequestLevel(),
                true);

        // Submit all partitions for execution
        List<Future<List<PartitionExecutor.IndexedResult<RepLine>>>> futures = submitPartitions(partitions,
                requestSemaphore, requestSpan);

        // Wait for completion with timeout
        List<PartitionExecutor.IndexedResult<RepLine>> allResults = awaitResults(futures);

        // Sort results by original index and extract reply lines
        return allResults
                .stream()
                .sorted(
                        Comparator.comparingInt(PartitionExecutor.IndexedResult::index))
                .map(PartitionExecutor.IndexedResult::reply)
                .collect(Collectors.toList());
    }

    private Map<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> partitionLines(List<ReqLine> lines) {
        Map<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> partitions = new LinkedHashMap<>();

        for (int i = 0; i < lines.size(); i++) {
            ReqLine line = lines.get(i);
            Object partitionValue = config.getPartitionExtractor().apply(line);
            PartitionKey key = PartitionKey.of(partitionValue);

            partitions
                    .computeIfAbsent(key, k -> new ArrayList<>())
                    .add(new PartitionExecutor.IndexedLine<>(i, line));
        }

        return partitions;
    }

    private List<Future<List<PartitionExecutor.IndexedResult<RepLine>>>> submitPartitions(
            Map<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> partitions,
            Semaphore requestSemaphore,
            SpanContext requestSpan) {
        List<Future<List<PartitionExecutor.IndexedResult<RepLine>>>> futures = new ArrayList<>();

        for (Map.Entry<PartitionKey, List<PartitionExecutor.IndexedLine<ReqLine>>> entry : partitions.entrySet()) {
            PartitionKey key = entry.getKey();
            List<PartitionExecutor.IndexedLine<ReqLine>> partitionLines = entry.getValue();

            PartitionExecutor<ReqLine, RepLine> executor = new PartitionExecutor<>(
                    key,
                    partitionLines,
                    config,
                    requestSpan);

            Future<List<PartitionExecutor.IndexedResult<RepLine>>> future = this.executor.submit(executor::process,
                    requestSemaphore);

            futures.add(future);
        }

        return futures;
    }

    private List<PartitionExecutor.IndexedResult<RepLine>> awaitResults(
            List<Future<List<PartitionExecutor.IndexedResult<RepLine>>>> futures)
            throws InterruptedException, TimeoutException {
        List<PartitionExecutor.IndexedResult<RepLine>> allResults = new ArrayList<>();
        long timeoutMs = config.getTimeout().isEnabled()
                ? config.getTimeout().getTimeout().toMillis()
                : Long.MAX_VALUE;
        long deadline = System.currentTimeMillis() + timeoutMs;

        for (Future<List<PartitionExecutor.IndexedResult<RepLine>>> future : futures) {
            try {
                long remainingTime = deadline - System.currentTimeMillis();

                if (remainingTime <= 0) {
                    log.warn(
                            "Timeout reached, cancelling remaining partitions");
                    cancelRemainingFutures(futures);
                    throw new TimeoutException("Request processing timed out");
                }

                List<PartitionExecutor.IndexedResult<RepLine>> results = future.get(remainingTime,
                        TimeUnit.MILLISECONDS);
                allResults.addAll(results);
            } catch (ExecutionException e) {
                log.error("Partition execution failed", e.getCause());
                // Continue processing other partitions
            } catch (TimeoutException e) {
                log.warn(
                        "Partition timed out, cancelling remaining partitions");
                cancelRemainingFutures(futures);
                throw e;
            }
        }

        return allResults;
    }

    private void cancelRemainingFutures(
            List<Future<List<PartitionExecutor.IndexedResult<RepLine>>>> futures) {
        for (Future<?> future : futures) {
            if (!future.isDone()) {
                future.cancel(true);
            }
        }
    }
}
