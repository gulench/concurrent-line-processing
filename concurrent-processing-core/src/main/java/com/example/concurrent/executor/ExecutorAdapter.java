package com.example.concurrent.executor;

import java.util.List;
import java.util.concurrent.*;

/**
 * Adapter that wraps a simple Executor into an ExecutorService.
 * This allows the library to work with Spring's TaskExecutor while
 * maintaining ExecutorService capabilities internally.
 */
class ExecutorAdapter extends AbstractExecutorService {

    private final Executor delegate;
    private volatile boolean shutdown = false;

    ExecutorAdapter(Executor delegate) {
        this.delegate = delegate;
    }

    @Override
    public void execute(Runnable command) {
        if (shutdown) {
            throw new RejectedExecutionException("Executor has been shutdown");
        }
        delegate.execute(command);
    }

    @Override
    public <T> Future<T> submit(Callable<T> task) {
        if (shutdown) {
            throw new RejectedExecutionException("Executor has been shutdown");
        }

        FutureTask<T> ftask = new FutureTask<>(task);
        delegate.execute(ftask);
        return ftask;
    }

    @Override
    public void shutdown() {
        shutdown = true;
    }

    @Override
    public List<Runnable> shutdownNow() {
        shutdown = true;
        // Cannot interrupt tasks in a plain Executor
        return List.of();
    }

    @Override
    public boolean isShutdown() {
        return shutdown;
    }

    @Override
    public boolean isTerminated() {
        // Cannot track termination in a plain Executor
        return shutdown;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
        // Cannot wait for termination in a plain Executor
        return shutdown;
    }
}
