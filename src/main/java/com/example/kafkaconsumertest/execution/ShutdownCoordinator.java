package com.example.kafkaconsumertest.execution;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.KafkaConsumer;

/**
 * Coordinates idempotent worker shutdown by waking consumers and awaiting executor termination.
 */
public final class ShutdownCoordinator {

    private final RunController runController;
    private final List<KafkaConsumer<byte[], byte[]>> consumers = new CopyOnWriteArrayList<>();
    private final AtomicBoolean shutdownInitiated = new AtomicBoolean(false);

    private volatile ExecutorService executorService;

    /**
     * Creates a shutdown coordinator bound to the shared run controller.
     *
     * @param runController run controller receiving stop requests
     */
    public ShutdownCoordinator(final RunController runController) {
        this.runController = Objects.requireNonNull(runController, "runController");
    }

    /**
     * Registers a worker-owned consumer for wakeup during forced shutdown.
     *
     * @param consumer worker consumer instance
     */
    public void registerConsumer(final KafkaConsumer<byte[], byte[]> consumer) {
        consumers.add(Objects.requireNonNull(consumer, "consumer"));
    }

    /**
     * Registers the worker executor service.
     *
     * @param executorService fixed worker thread pool
     */
    public void registerExecutor(final ExecutorService executorService) {
        this.executorService = Objects.requireNonNull(executorService, "executorService");
    }

    /**
     * Waits for workers to finish naturally and forces shutdown when the timeout elapses.
     *
     * @param timeout maximum time to wait for worker threads
     * @return {@code true} when the executor terminated
     */
    public boolean awaitCompletion(final Duration timeout) {
        if (executorService == null) {
            return true;
        }
        executorService.shutdown();
        if (awaitExecutorTermination(timeout)) {
            return true;
        }
        initiateShutdown();
        return awaitExecutorTermination(timeout);
    }

    /**
     * Initiates forced shutdown once and waits for worker termination.
     *
     * @param timeout maximum time to wait for worker threads
     * @return {@code true} when the executor terminated within the timeout
     */
    public boolean shutdownAndAwait(final Duration timeout) {
        initiateShutdown();
        if (executorService != null) {
            executorService.shutdown();
        }
        return awaitExecutorTermination(timeout);
    }

    private void initiateShutdown() {
        if (!shutdownInitiated.compareAndSet(false, true)) {
            return;
        }
        runController.requestStop("shutdown requested");
        for (KafkaConsumer<byte[], byte[]> consumer : consumers) {
            consumer.wakeup();
        }
    }

    private boolean awaitExecutorTermination(final Duration timeout) {
        if (executorService == null) {
            return true;
        }
        try {
            if (executorService.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                return true;
            }
            executorService.shutdownNow();
            return executorService.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            executorService.shutdownNow();
            return false;
        }
    }
}
