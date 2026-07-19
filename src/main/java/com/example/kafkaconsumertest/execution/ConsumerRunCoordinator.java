package com.example.kafkaconsumertest.execution;

import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;

/**
 * Starts worker threads, waits for completion, and coordinates shutdown.
 */
public final class ConsumerRunCoordinator {

    private static final Duration SHUTDOWN_TIMEOUT = Duration.ofMinutes(5);

    private final KafkaConsumerTestProperties properties;
    private final WorkerFactory workerFactory;
    private final ShutdownCoordinator shutdownCoordinator;

    /**
     * Creates a run coordinator.
     *
     * @param properties           application properties
     * @param workerFactory        worker factory
     * @param shutdownCoordinator  shutdown coordinator
     */
    public ConsumerRunCoordinator(
            final KafkaConsumerTestProperties properties,
            final WorkerFactory workerFactory,
            final ShutdownCoordinator shutdownCoordinator) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.workerFactory = Objects.requireNonNull(workerFactory, "workerFactory");
        this.shutdownCoordinator = Objects.requireNonNull(shutdownCoordinator, "shutdownCoordinator");
    }

    /**
     * Creates workers, runs them to completion, and shuts down the executor.
     *
     * @return {@code 0} when workers terminate cleanly, otherwise {@code 1}
     */
    public int run() {
        final int workerCount = properties.getWorkers().getCount();
        final ExecutorService executorService = Executors.newFixedThreadPool(workerCount, workerThreadFactory());
        shutdownCoordinator.registerExecutor(executorService);

        final List<ConsumerWorker> workers = new ArrayList<>(workerCount);
        for (int index = 0; index < workerCount; index++) {
            workers.add(workerFactory.createWorker(new WorkerId(index)));
        }

        for (ConsumerWorker worker : workers) {
            executorService.submit(worker);
        }

        final boolean terminated = shutdownCoordinator.awaitCompletion(SHUTDOWN_TIMEOUT);
        return terminated && allWorkersStopped(workers) ? 0 : 1;
    }

    private static boolean allWorkersStopped(final List<ConsumerWorker> workers) {
        for (ConsumerWorker worker : workers) {
            if (worker.lifecycle() == WorkerLifecycle.FAILED) {
                return false;
            }
        }
        return true;
    }

    private static ThreadFactory workerThreadFactory() {
        return runnable -> {
            final Thread thread = new Thread(runnable);
            thread.setName("consumer-worker-" + thread.threadId());
            thread.setDaemon(false);
            return thread;
        };
    }
}
