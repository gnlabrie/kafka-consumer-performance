package com.example.kafkaconsumertest.statistics;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;

/**
 * Dedicated-thread CSV writer that drains a bounded statistics queue.
 *
 * @param <T> statistics event type
 */
public abstract class CsvStatisticsWriter<T> implements AutoCloseable {

    private static final long POLL_TIMEOUT_MS = 250L;

    private final BlockingQueue<T> queue;
    private final Path outputPath;
    private final String threadName;
    private final Thread writerThread;
    private volatile boolean running;
    private CSVPrinter printer;

    /**
     * Creates a CSV writer for one statistics stream.
     *
     * @param queue       source queue to drain
     * @param outputPath  destination CSV file
     * @param threadName  writer thread name
     */
    protected CsvStatisticsWriter(
            final BlockingQueue<T> queue,
            final Path outputPath,
            final String threadName) {
        this.queue = queue;
        this.outputPath = outputPath;
        this.threadName = threadName;
        this.writerThread = new Thread(this::runWriterLoop, threadName);
        this.writerThread.setDaemon(true);
    }

    /**
     * Starts the dedicated writer thread.
     *
     * @throws IOException when the output file cannot be opened
     */
    public void start() throws IOException {
        final Path parent = outputPath.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        final BufferedWriter writer = Files.newBufferedWriter(outputPath, StandardCharsets.UTF_8);
        printer = new CSVPrinter(writer, CSVFormat.DEFAULT);
        writeHeader(printer);
        printer.flush();
        running = true;
        writerThread.start();
    }

    /**
     * Stops the writer thread and flushes remaining rows.
     */
    public void stopAndFlush() {
        running = false;
        writerThread.interrupt();
        try {
            writerThread.join(TimeUnit.SECONDS.toMillis(30));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
        drainRemainingRows();
        closePrinter();
    }

    /**
     * @return output CSV path
     */
    public Path outputPath() {
        return outputPath;
    }

    @Override
    public void close() {
        stopAndFlush();
    }

    /**
     * Writes the CSV header row.
     *
     * @param csvPrinter open CSV printer
     * @throws IOException when writing fails
     */
    protected abstract void writeHeader(CSVPrinter csvPrinter) throws IOException;

    /**
     * Writes one statistics row.
     *
     * @param csvPrinter open CSV printer
     * @param stat       statistics event
     * @throws IOException when writing fails
     */
    protected abstract void writeRow(CSVPrinter csvPrinter, T stat) throws IOException;

    /**
     * Formats an instant as UTC ISO-8601 text.
     *
     * @param instant timestamp
     * @return formatted timestamp or empty string when {@code null}
     */
    protected static String formatInstant(final Instant instant) {
        return instant == null ? "" : instant.toString();
    }

    private void runWriterLoop() {
        while (running || !queue.isEmpty()) {
            try {
                final T stat = queue.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (stat != null) {
                    writeRowSafely(stat);
                }
            } catch (InterruptedException exception) {
                if (!running) {
                    break;
                }
            }
        }
    }

    private void drainRemainingRows() {
        T stat;
        while ((stat = queue.poll()) != null) {
            writeRowSafely(stat);
        }
    }

    private void writeRowSafely(final T stat) {
        if (printer == null) {
            return;
        }
        try {
            writeRow(printer, stat);
            printer.flush();
        } catch (IOException exception) {
            throw new IllegalStateException("Failed to write statistics row to " + outputPath, exception);
        }
    }

    private void closePrinter() {
        if (printer == null) {
            return;
        }
        try {
            printer.close();
        } catch (IOException exception) {
            throw new IllegalStateException("Failed to close CSV writer for " + outputPath, exception);
        }
    }
}
