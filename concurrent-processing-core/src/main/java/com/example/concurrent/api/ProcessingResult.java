package com.example.concurrent.api;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Result of processing a request, containing the reply and metadata about the
 * processing.
 *
 * @param <RepLine> the type of reply line
 */
public final class ProcessingResult<RepLine> {

    private final List<RepLine> replyLines;
    private final ProcessingMetrics metrics;
    private final boolean completedSuccessfully;
    private final boolean timedOut;

    private ProcessingResult(
            List<RepLine> replyLines,
            ProcessingMetrics metrics,
            boolean completedSuccessfully,
            boolean timedOut) {
        this.replyLines = List.copyOf(replyLines);
        this.metrics = Objects.requireNonNull(
                metrics,
                "Metrics cannot be null");
        this.completedSuccessfully = completedSuccessfully;
        this.timedOut = timedOut;
    }

    /**
     * Creates a successful processing result.
     */
    public static <RepLine> ProcessingResult<RepLine> success(
            List<RepLine> replyLines,
            ProcessingMetrics metrics) {
        return new ProcessingResult<>(replyLines, metrics, true, false);
    }

    /**
     * Creates a partial processing result (some lines failed or timed out).
     */
    public static <RepLine> ProcessingResult<RepLine> partial(
            List<RepLine> replyLines,
            ProcessingMetrics metrics,
            boolean timedOut) {
        return new ProcessingResult<>(replyLines, metrics, false, timedOut);
    }

    /**
     * Returns the reply lines in the same order as the request lines.
     */
    public List<RepLine> getReplyLines() {
        return replyLines;
    }

    /**
     * Returns processing metrics.
     */
    public ProcessingMetrics getMetrics() {
        return metrics;
    }

    /**
     * Returns true if all lines were processed successfully.
     */
    public boolean isCompletedSuccessfully() {
        return completedSuccessfully;
    }

    /**
     * Returns true if processing timed out.
     */
    public boolean isTimedOut() {
        return timedOut;
    }

    /**
     * Metrics collected during request processing.
     */
    public static final class ProcessingMetrics {

        private final int totalLines;
        private final int successfulLines;
        private final int failedLines;
        private final int timedOutLines;
        private final int partitionsProcessed;
        private final Duration totalDuration;

        public ProcessingMetrics(
                int totalLines,
                int successfulLines,
                int failedLines,
                int timedOutLines,
                int partitionsProcessed,
                Duration totalDuration) {
            this.totalLines = totalLines;
            this.successfulLines = successfulLines;
            this.failedLines = failedLines;
            this.timedOutLines = timedOutLines;
            this.partitionsProcessed = partitionsProcessed;
            this.totalDuration = Objects.requireNonNull(totalDuration);
        }

        public int getTotalLines() {
            return totalLines;
        }

        public int getSuccessfulLines() {
            return successfulLines;
        }

        public int getFailedLines() {
            return failedLines;
        }

        public int getTimedOutLines() {
            return timedOutLines;
        }

        public int getPartitionsProcessed() {
            return partitionsProcessed;
        }

        public Duration getTotalDuration() {
            return totalDuration;
        }

        @Override
        public String toString() {
            return ("ProcessingMetrics{" +
                    "total=" +
                    totalLines +
                    ", successful=" +
                    successfulLines +
                    ", failed=" +
                    failedLines +
                    ", timedOut=" +
                    timedOutLines +
                    ", partitions=" +
                    partitionsProcessed +
                    ", duration=" +
                    totalDuration +
                    '}');
        }
    }
}
