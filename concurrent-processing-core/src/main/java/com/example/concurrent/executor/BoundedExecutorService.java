package com.example.concurrent.executor;

import com.example.concurrent.config.BackpressureStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.*;

/**
 * ExecutorService that enforces hierarchical concurrency limits.
 * Supports system-level and request-level semaphores.
 *
 * Accepts either ExecutorService or plain Executor (e.g., Spring TaskExecutor).
 */
public class BoundedExecutorService {

    private static final Logger log = LoggerFactory.getLogger(BoundedExecutorService.class);

    private final ExecutorService delegate;
    private final Semaphore systemSemaphore;
    private final BackpressureStrategy backpressure;
    private final Duration blockTimeout;

    /**
     * Creates a BoundedExecutorService using a ThreadFactory.
     * This creates a new virtual thread-per-task executor.
     */
    public BoundedExecutorService(ThreadFactory threadFactory,
            int systemLevelConcurrency,
            BackpressureStrategy backpressure) {
        this(Executors.newThreadPerTaskExecutor(threadFactory),
                systemLevelConcurrency,
                backpressure);
    }

    /**
     * Creates a BoundedExecutorService using an existing Executor.
     * This allows integration with Spring TaskExecutor and TaskDecorator.
     *
     * If the executor is already an ExecutorService, it's used directly.
     * Otherwise, it's wrapped in an adapter that provides ExecutorService
     * capabilities.
     */
    public BoundedExecutorService(Executor executor,
            int systemLevelConcurrency,
            BackpressureStrategy backpressure) {
        if (executor instanceof ExecutorService es) {
            this.delegate = es;
        } else {
            this.delegate = new ExecutorAdapter(executor);
        }
        this.systemSemaphore = new Semaphore(systemLevelConcurrency, true);
        this.backpressure = backpressure;
        this.blockTimeout = Duration.ofSeconds(5);
    }

    /**
     * Submits a task and returns CompletableFuture.
     * Better for timeout handling and composition.
     */
    public <T> CompletableFuture<T> submitAsync(
            Callable<T> task,
            Semaphore requestSemaphore) {

        CompletableFuture<T> cf = new CompletableFuture<>();

        delegate.execute(() -> {
            try {
                // Acquire permits
                acquirePermit(systemSemaphore, "system");
                acquirePermit(requestSemaphore, "request");

                // Execute task
                T result = task.call();
                cf.complete(result);

            } catch (Exception e) {
                cf.completeExceptionally(e);
            } finally {
                // Release permits
                requestSemaphore.release();
                systemSemaphore.release();
            }
        });

        return cf;
    }

    /**
     * Submits a task with request-level concurrency control.
     */
    public <T> Future<T> submit(Callable<T> task, Semaphore requestSemaphore) {
        return delegate.submit(() -> {
            // Acquire system-level permit
            if (!acquirePermit(systemSemaphore, "system")) {
                throw new RejectedExecutionException("System concurrency limit reached");
            }

            try {
                // Acquire request-level permit
                if (!acquirePermit(requestSemaphore, "request")) {
                    throw new RejectedExecutionException("Request concurrency limit reached");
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
                        log.warn("Failed to acquire {} semaphore (reject strategy)", level);
                        return false;
                    }
                    return true;

                case TIMEOUT:
                    if (!semaphore.tryAcquire(blockTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                        log.warn("Timeout waiting for {} semaphore", level);
                        return false;
                    }
                    return true;

                default:
                    throw new IllegalStateException("Unknown backpressure strategy: " + backpressure);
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
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        return delegate.awaitTermination(timeout, unit);
    }
}
