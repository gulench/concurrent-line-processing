package com.example.concurrent.executor;

import com.example.concurrent.config.BackpressureStrategy;

import java.time.Duration;
import java.util.concurrent.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ExecutorService that enforces hierarchical concurrency limits.
 * Supports system-level and request-level semaphores.
 */
public class BoundedExecutorService {

    private static final Logger log = LoggerFactory.getLogger(
            BoundedExecutorService.class);

    private final ExecutorService delegate;
    private final Semaphore systemSemaphore;
    private final BackpressureStrategy backpressure;
    private final Duration blockTimeout;

    public BoundedExecutorService(
            ThreadFactory threadFactory,
            int systemLevelConcurrency,
            BackpressureStrategy backpressure) {
        this.delegate = Executors.newThreadPerTaskExecutor(threadFactory);
        this.systemSemaphore = new Semaphore(systemLevelConcurrency, true);
        this.backpressure = backpressure;
        this.blockTimeout = Duration.ofSeconds(5);
    }

    /**
     * Submits a task with request-level concurrency control.
     */
    public <T> Future<T> submit(Callable<T> task, Semaphore requestSemaphore) {
        return delegate.submit(() -> {
            // Acquire system-level permit
            if (!acquirePermit(systemSemaphore, "system")) {
                throw new RejectedExecutionException(
                        "System concurrency limit reached");
            }

            try {
                // Acquire request-level permit
                if (!acquirePermit(requestSemaphore, "request")) {
                    throw new RejectedExecutionException(
                            "Request concurrency limit reached");
                }

                try {
                    return task.call();
                } finally {
                    requestSemaphore.release();
                }
            } finally {
                systemSemaphore.release();
            }
        });
    }

    private boolean acquirePermit(Semaphore semaphore, String level) {
        try {
            switch (backpressure) {
                case BLOCK:
                    semaphore.acquire();
                    return true;
                case REJECT:
                    if (!semaphore.tryAcquire()) {
                        log.warn(
                                "Failed to acquire {} semaphore (reject strategy)",
                                level);
                        return false;
                    }
                    return true;
                case TIMEOUT:
                    if (!semaphore.tryAcquire(
                            blockTimeout.toMillis(),
                            TimeUnit.MILLISECONDS)) {
                        log.warn("Timeout waiting for {} semaphore", level);
                        return false;
                    }
                    return true;
                default:
                    throw new IllegalStateException(
                            "Unknown backpressure strategy: " + backpressure);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while acquiring {} semaphore", level, e);
            return false;
        }
    }

    /**
     * Shuts down the executor gracefully.
     */
    public void shutdown() {
        delegate.shutdown();
    }

    /**
     * Attempts to stop all actively executing tasks and returns
     * a list of tasks that were awaiting execution.
     */
    public void shutdownNow() {
        delegate.shutdownNow();
    }

    /**
     * Blocks until all tasks have completed after a shutdown request,
     * or the timeout occurs, or the current thread is interrupted.
     */
    public boolean awaitTermination(long timeout, TimeUnit unit)
            throws InterruptedException {
        return delegate.awaitTermination(timeout, unit);
    }
}
