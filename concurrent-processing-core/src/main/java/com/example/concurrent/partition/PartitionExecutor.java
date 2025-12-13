package com.example.concurrent.partition;

import com.example.concurrent.api.PartitionKey;
import com.example.concurrent.api.ProcessingConfig;
import com.example.concurrent.config.ErrorHandlingStrategy;
import com.example.concurrent.observability.MetricsCollector;
import com.example.concurrent.observability.SpanContext;
import com.example.concurrent.observability.TraceContextPropagator;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executes all lines within a single partition sequentially.
 *
 * @param <ReqLine> the request line type
 * @param <RepLine> the reply line type
 */
public class PartitionExecutor<ReqLine, RepLine> {

    private static final Logger log = LoggerFactory.getLogger(
            PartitionExecutor.class);

    private final PartitionKey partitionKey;
    private final List<IndexedLine<ReqLine>> lines;
    private final Function<ReqLine, RepLine> lineProcessor;
    private final BiFunction<ReqLine, Throwable, RepLine> errorMapper;
    private final ErrorHandlingStrategy errorHandling;
    private final SpanContext partitionSpan;
    private final MetricsCollector metrics;
    private final TraceContextPropagator tracePropagator;

    public PartitionExecutor(
            PartitionKey partitionKey,
            List<IndexedLine<ReqLine>> lines,
            ProcessingConfig<?, ReqLine, RepLine> config,
            SpanContext requestSpan) {
        this.partitionKey = partitionKey;
        this.lines = lines;
        this.lineProcessor = config.getLineProcessor();
        this.errorMapper = config.getErrorMapper();
        this.errorHandling = config.getErrorHandling();
        this.metrics = config.getObservability().getMetricsCollector();
        this.tracePropagator = config.getObservability().getTracePropagator();
        this.partitionSpan = tracePropagator.startPartitionSpan(
                requestSpan,
                partitionKey.getValue().toString());
    }

    /**
     * Processes all lines in this partition sequentially.
     * Returns a list of results with the same indices as the input lines.
     */
    public List<IndexedResult<RepLine>> process() {
        List<IndexedResult<RepLine>> results = new ArrayList<>(lines.size());
        long partitionStartTime = System.currentTimeMillis();

        try (AutoCloseable scope = partitionSpan.makeCurrent()) {
            partitionSpan.addAttribute(
                    "partition.key",
                    partitionKey.getValue().toString());
            partitionSpan.addAttribute("partition.size", lines.size());

            for (IndexedLine<ReqLine> indexedLine : lines) {
                if (Thread.currentThread().isInterrupted()) {
                    log.warn(
                            "Partition {} interrupted, remaining lines will timeout",
                            partitionKey);
                    handleRemainingLinesAsTimeout(results, indexedLine.index());
                    break;
                }

                IndexedResult<RepLine> result = processLine(indexedLine);
                results.add(result);

                // Fail-fast if configured and line failed
                if (errorHandling == ErrorHandlingStrategy.FAIL_FAST &&
                        !result.isSuccess()) {
                    log.debug(
                            "Fail-fast triggered in partition {}",
                            partitionKey);
                    handleRemainingLinesAsTimeout(
                            results,
                            indexedLine.index() + 1);
                    break;
                }
            }

            partitionSpan.setStatus(SpanContext.SpanStatus.OK);
        } catch (Exception e) {
            log.error(
                    "Unexpected error processing partition {}",
                    partitionKey,
                    e);
            partitionSpan.recordException(e);
            partitionSpan.setStatus(SpanContext.SpanStatus.ERROR);
        } finally {
            long duration = System.currentTimeMillis() - partitionStartTime;
            metrics.recordPartitionDuration(duration);
            partitionSpan.end();
        }

        return results;
    }

    private IndexedResult<RepLine> processLine(
            IndexedLine<ReqLine> indexedLine) {
        SpanContext lineSpan = tracePropagator.startLineSpan(
                partitionSpan,
                indexedLine.index());
        long startTime = System.currentTimeMillis();

        try (AutoCloseable scope = lineSpan.makeCurrent()) {
            lineSpan.addAttribute("line.index", indexedLine.index());

            RepLine reply = lineProcessor.apply(indexedLine.line());

            lineSpan.setStatus(SpanContext.SpanStatus.OK);
            metrics.recordLineProcessed(MetricsCollector.LineStatus.SUCCESS);

            return IndexedResult.success(indexedLine.index(), reply);
        } catch (Exception e) {
            log.debug(
                    "Error processing line {} in partition {}",
                    indexedLine.index(),
                    partitionKey,
                    e);

            lineSpan.recordException(e);
            lineSpan.setStatus(SpanContext.SpanStatus.ERROR);
            metrics.recordLineProcessed(MetricsCollector.LineStatus.ERROR);

            RepLine errorReply = errorMapper.apply(indexedLine.line(), e);
            return IndexedResult.failure(indexedLine.index(), errorReply, e);
        } finally {
            long duration = System.currentTimeMillis() - startTime;
            metrics.recordLineDuration(duration);
            lineSpan.end();
        }
    }

    private void handleRemainingLinesAsTimeout(
            List<IndexedResult<RepLine>> results,
            int fromIndex) {
        TimeoutException timeoutEx = new TimeoutException(
                "Processing timed out");

        for (int i = fromIndex; i < lines.size(); i++) {
            IndexedLine<ReqLine> line = lines.get(i);
            RepLine errorReply = errorMapper.apply(line.line(), timeoutEx);
            results.add(IndexedResult.timeout(line.index(), errorReply));
            metrics.recordLineProcessed(MetricsCollector.LineStatus.TIMEOUT);
        }
    }

    /**
     * Request line with its original index in the request.
     */
    public record IndexedLine<ReqLine>(int index, ReqLine line) {
    }

    /**
     * Result of processing a line, with its original index.
     */
    public record IndexedResult<RepLine>(
            int index,
            RepLine reply,
            boolean isSuccess,
            boolean isTimeout) {
        public static <RepLine> IndexedResult<RepLine> success(
                int index,
                RepLine reply) {
            return new IndexedResult<>(index, reply, true, false);
        }

        public static <RepLine> IndexedResult<RepLine> failure(
                int index,
                RepLine reply,
                Throwable cause) {
            return new IndexedResult<>(index, reply, false, false);
        }

        public static <RepLine> IndexedResult<RepLine> timeout(
                int index,
                RepLine reply) {
            return new IndexedResult<>(index, reply, false, true);
        }
    }
}
