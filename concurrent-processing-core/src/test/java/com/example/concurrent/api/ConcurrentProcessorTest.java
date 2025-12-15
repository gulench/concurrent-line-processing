package com.example.concurrent.api;

import com.example.concurrent.config.ConcurrencyConfig;
import com.example.concurrent.config.ErrorHandlingStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class ConcurrentProcessorTest {

    private ConcurrentProcessor<TestRequest, TestLine, TestReply> processor;

    @AfterEach
    void cleanup() {
        if (processor != null) {
            processor.shutdown();
        }
    }

    @Test
    void shouldProcessLinesInSameOrder() {
        // Given
        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> new TestReply(line.id(), "SUCCESS"))
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .build();

        processor = ConcurrentProcessor.create(config);

        TestRequest request = new TestRequest(List.of(
                new TestLine("1", "A"),
                new TestLine("2", "B"),
                new TestLine("3", "A"),
                new TestLine("4", "C"),
                new TestLine("5", "B")));

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertEquals(5, result.getReplyLines().size());
        assertEquals("1", result.getReplyLines().get(0).id());
        assertEquals("2", result.getReplyLines().get(1).id());
        assertEquals("3", result.getReplyLines().get(2).id());
        assertEquals("4", result.getReplyLines().get(3).id());
        assertEquals("5", result.getReplyLines().get(4).id());
    }

    @Test
    void shouldProcessPartitionsConcurrently() {
        // Given
        AtomicInteger concurrent = new AtomicInteger(0);
        AtomicInteger maxConcurrent = new AtomicInteger(0);

        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> {
                    int current = concurrent.incrementAndGet();
                    maxConcurrent.updateAndGet(max -> Math.max(max, current));
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    concurrent.decrementAndGet();
                    return new TestReply(line.id(), "SUCCESS");
                })
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .concurrency(ConcurrencyConfig.builder()
                        .systemLevel(10)
                        .requestLevel(10)
                        .build())
                .build();

        processor = ConcurrentProcessor.create(config);

        // Create request with multiple partitions
        TestRequest request = new TestRequest(
                IntStream.range(0, 30)
                        .mapToObj(i -> new TestLine(String.valueOf(i), "P" + (i % 3)))
                        .toList());

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertEquals(30, result.getReplyLines().size());
        assertTrue(maxConcurrent.get() > 1, "Should process partitions concurrently");
        assertTrue(result.isCompletedSuccessfully());
    }

    @Test
    void shouldProcessLinesWithinPartitionSequentially() {
        // Given
        AtomicInteger processingCount = new AtomicInteger(0);

        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> {
                    int count = processingCount.incrementAndGet();
                    // If sequential, count should always be 1
                    assertEquals(1, count, "Lines within partition should be sequential");
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    processingCount.decrementAndGet();
                    return new TestReply(line.id(), "SUCCESS");
                })
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .build();

        processor = ConcurrentProcessor.create(config);

        // All lines in same partition
        TestRequest request = new TestRequest(
                IntStream.range(0, 10)
                        .mapToObj(i -> new TestLine(String.valueOf(i), "SAME"))
                        .toList());

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertEquals(10, result.getReplyLines().size());
        assertTrue(result.isCompletedSuccessfully());
    }

    @Test
    void shouldHandleErrorsWithContinueStrategy() {
        // Given
        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> {
                    if (line.id().equals("2")) {
                        throw new RuntimeException("Simulated error");
                    }
                    return new TestReply(line.id(), "SUCCESS");
                })
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .errorHandling(ErrorHandlingStrategy.CONTINUE)
                .build();

        processor = ConcurrentProcessor.create(config);

        TestRequest request = new TestRequest(List.of(
                new TestLine("1", "A"),
                new TestLine("2", "A"),
                new TestLine("3", "A")));

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertEquals(3, result.getReplyLines().size());
        assertEquals("SUCCESS", result.getReplyLines().get(0).status());
        assertEquals("ERROR", result.getReplyLines().get(1).status());
        assertEquals("SUCCESS", result.getReplyLines().get(2).status());
        assertFalse(result.isCompletedSuccessfully());
    }

    @Test
    void shouldHandleErrorsWithFailFastStrategy() {
        // Given
        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> {
                    if (line.id().equals("2")) {
                        throw new RuntimeException("Simulated error");
                    }
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    return new TestReply(line.id(), "SUCCESS");
                })
                .errorMapper((line, ex) -> {
                    if (ex instanceof TimeoutException) {
                        return new TestReply(line.id(), "TIMEOUT");
                    }
                    return new TestReply(line.id(), "ERROR");
                })
                .errorHandling(ErrorHandlingStrategy.FAIL_FAST)
                .build();

        processor = ConcurrentProcessor.create(config);

        TestRequest request = new TestRequest(List.of(
                new TestLine("1", "A"),
                new TestLine("2", "A"),
                new TestLine("3", "A"),
                new TestLine("4", "A")));

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertEquals(4, result.getReplyLines().size());
        assertEquals("SUCCESS", result.getReplyLines().get(0).status());
        assertEquals("ERROR", result.getReplyLines().get(1).status());
        // Lines 3 and 4 should be marked as timeout due to fail-fast
        assertEquals("TIMEOUT", result.getReplyLines().get(2).status());
        assertEquals("TIMEOUT", result.getReplyLines().get(3).status());
    }

    @Test
    void shouldHandleTimeout() {
        // Given
        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> {
                    try {
                        // Sleep longer than timeout
                        Thread.sleep(5000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    return new TestReply(line.id(), "SUCCESS");
                })
                .errorMapper((line, ex) -> new TestReply(line.id(), "TIMEOUT"))
                .timeout(Duration.ofMillis(100))
                .build();

        processor = ConcurrentProcessor.create(config);

        TestRequest request = new TestRequest(List.of(
                new TestLine("1", "A")));

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertTrue(result.isTimedOut());
        assertFalse(result.isCompletedSuccessfully());
        assertEquals(1, result.getReplyLines().size());
        assertEquals("TIMEOUT", result.getReplyLines().get(0).status());
    }

    @Test
    void shouldCollectPartialResultsOnTimeout() {
        // Given
        AtomicInteger callCount = new AtomicInteger(0);

        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> {
                    int count = callCount.incrementAndGet();
                    if ("slow".equals(line.partitionKey())) {
                        try {
                            // Exceeds timeout
                            Thread.sleep(5000);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    } else {
                        try {
                            // Completes quickly
                            Thread.sleep(10);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }
                    return new TestReply(line.id(), "SUCCESS");
                })
                .errorMapper((line, ex) -> new TestReply(line.id(), "TIMEOUT"))
                .timeout(Duration.ofMillis(200))
                .build();

        processor = ConcurrentProcessor.create(config);

        TestRequest request = new TestRequest(List.of(
                new TestLine("1", "fast"), // Should complete
                new TestLine("2", "slow"), // Will timeout
                new TestLine("3", "fast"), // Should complete
                new TestLine("4", "slow2") // Will timeout
        ));

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertTrue(result.isTimedOut(), "Should be marked as timed out");
        assertFalse(result.isCompletedSuccessfully(), "Should not be fully successful");

        // Should have all 4 lines in response (partial + timeout)
        assertEquals(4, result.getReplyLines().size(), "Should have reply for all lines");

        ProcessingResult.ProcessingMetrics metrics = result.getMetrics();
        assertEquals(4, metrics.getTotalLines(), "Total lines");

        // At least some should succeed (the fast ones)
        assertTrue(metrics.getSuccessfulLines() > 0,
                "Some lines should complete successfully");

        // Some should timeout (the slow ones)
        assertTrue(metrics.getTimedOutLines() > 0,
                "Some lines should timeout");

        // Verify order is preserved
        assertEquals("1", result.getReplyLines().get(0).id());
        assertEquals("2", result.getReplyLines().get(1).id());
        assertEquals("3", result.getReplyLines().get(2).id());
        assertEquals("4", result.getReplyLines().get(3).id());
    }

    @Test
    void shouldWaitConcurrentlyNotSequentially() {
        // Given
        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> {
                    try {
                        // Each partition takes 100ms
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    return new TestReply(line.id(), "SUCCESS");
                })
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .concurrency(ConcurrencyConfig.builder()
                        .systemLevel(10)
                        .requestLevel(10)
                        .build())
                .build();

        processor = ConcurrentProcessor.create(config);

        // Create 5 partitions, each with one line
        TestRequest request = new TestRequest(
                IntStream.range(0, 5)
                        .mapToObj(i -> new TestLine(String.valueOf(i), "P" + i))
                        .toList());

        // When
        long start = System.currentTimeMillis();
        ProcessingResult<TestReply> result = processor.process(request);
        long duration = System.currentTimeMillis() - start;

        // Then
        assertTrue(result.isCompletedSuccessfully());
        assertEquals(5, result.getReplyLines().size());

        // If sequential: would take 5 * 100ms = 500ms
        // If concurrent: should take ~100ms (all run in parallel)
        assertTrue(duration < 300,
                "Should complete in ~100ms (concurrent), not 500ms (sequential). Actual: " + duration + "ms");
    }

    @Test
    void shouldWorkWithDefaultExecutor() {
        // Given - using completely default config
        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> new TestReply(line.id(), "SUCCESS"))
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .build();

        processor = ConcurrentProcessor.create(config);

        TestRequest request = new TestRequest(List.of(
                new TestLine("1", "A"),
                new TestLine("2", "B"),
                new TestLine("3", "C")));

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then - should complete successfully with default executor
        assertTrue(result.isCompletedSuccessfully(),
                "Default executor should work properly");
        assertEquals(3, result.getReplyLines().size());
        assertEquals("SUCCESS", result.getReplyLines().get(0).status());
        assertEquals("SUCCESS", result.getReplyLines().get(1).status());
        assertEquals("SUCCESS", result.getReplyLines().get(2).status());
    }

    @Test
    void shouldHandleEmptyRequest() {
        // Given
        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> new TestReply(line.id(), "SUCCESS"))
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .build();

        processor = ConcurrentProcessor.create(config);

        TestRequest request = new TestRequest(List.of());

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertEquals(0, result.getReplyLines().size());
        assertTrue(result.isCompletedSuccessfully());
        assertEquals(0, result.getMetrics().getTotalLines());
    }

    @Test
    void shouldHandleNullPartitionKey() {
        // Given
        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(line -> null) // Returns null
                .lineProcessor(line -> new TestReply(line.id(), "SUCCESS"))
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .build();

        processor = ConcurrentProcessor.create(config);

        TestRequest request = new TestRequest(List.of(
                new TestLine("1", "A"),
                new TestLine("2", "B")));

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then - all lines should go to DEFAULT partition
        assertEquals(2, result.getReplyLines().size());
        assertTrue(result.isCompletedSuccessfully());
    }

    @Test
    void shouldEnforceRequestLevelConcurrency() {
        // Given
        AtomicInteger concurrentPartitions = new AtomicInteger(0);
        AtomicInteger maxConcurrentPartitions = new AtomicInteger(0);

        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> {
                    int current = concurrentPartitions.incrementAndGet();
                    maxConcurrentPartitions.updateAndGet(max -> Math.max(max, current));
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    concurrentPartitions.decrementAndGet();
                    return new TestReply(line.id(), "SUCCESS");
                })
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .concurrency(ConcurrencyConfig.builder()
                        .systemLevel(100)
                        .requestLevel(2) // Limit to 2 concurrent partitions
                        .build())
                .build();

        processor = ConcurrentProcessor.create(config);

        // Create request with 10 partitions
        TestRequest request = new TestRequest(
                IntStream.range(0, 10)
                        .mapToObj(i -> new TestLine(String.valueOf(i), "P" + i))
                        .toList());

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertEquals(10, result.getReplyLines().size());
        assertTrue(maxConcurrentPartitions.get() <= 2,
                "Should not exceed request-level concurrency limit");
    }

    @Test
    void shouldCorrectlyReportMetricsForPartialSuccess() {
        // Given
        ProcessingConfig<TestRequest, TestLine, TestReply> config = ProcessingConfig
                .<TestRequest, TestLine, TestReply>builder()
                .linesExtractor(TestRequest::lines)
                .partitionExtractor(TestLine::partitionKey)
                .lineProcessor(line -> {
                    // Fail lines 2 and 4
                    if (line.id().equals("2") || line.id().equals("4")) {
                        throw new RuntimeException("Simulated error");
                    }
                    return new TestReply(line.id(), "SUCCESS");
                })
                .errorMapper((line, ex) -> new TestReply(line.id(), "ERROR"))
                .errorHandling(ErrorHandlingStrategy.CONTINUE)
                .build();

        processor = ConcurrentProcessor.create(config);

        TestRequest request = new TestRequest(List.of(
                new TestLine("1", "A"),
                new TestLine("2", "A"),
                new TestLine("3", "B"),
                new TestLine("4", "B"),
                new TestLine("5", "C")));

        // When
        ProcessingResult<TestReply> result = processor.process(request);

        // Then
        assertFalse(result.isCompletedSuccessfully(), "Should not be fully successful");
        assertFalse(result.isTimedOut(), "Should not be timed out");

        ProcessingResult.ProcessingMetrics metrics = result.getMetrics();
        assertEquals(5, metrics.getTotalLines(), "Total lines");
        assertEquals(3, metrics.getSuccessfulLines(), "Successful lines");
        assertEquals(2, metrics.getFailedLines(), "Failed lines");
        assertEquals(0, metrics.getTimedOutLines(), "Timed out lines");

        // Verify reply lines
        assertEquals("SUCCESS", result.getReplyLines().get(0).status());
        assertEquals("ERROR", result.getReplyLines().get(1).status());
        assertEquals("SUCCESS", result.getReplyLines().get(2).status());
        assertEquals("ERROR", result.getReplyLines().get(3).status());
        assertEquals("SUCCESS", result.getReplyLines().get(4).status());
    }

    // Test domain classes
    record TestRequest(List<TestLine> lines) {
    }

    record TestLine(String id, String partitionKey) {
    }

    record TestReply(String id, String status) {
    }
}
