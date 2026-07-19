package com.example.kafkaconsumertest.statistics;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.BlockingQueue;
import org.apache.commons.csv.CSVPrinter;

/**
 * CSV writer for offset commit statistics.
 */
public final class CommitCsvWriter extends CsvStatisticsWriter<CommitStat> {

    /**
     * Creates a commit CSV writer.
     *
     * @param queue       commit statistics queue
     * @param outputPath  destination CSV file
     */
    public CommitCsvWriter(final BlockingQueue<CommitStat> queue, final Path outputPath) {
        super(queue, outputPath, "commit-csv-writer");
    }

    @Override
    protected void writeHeader(final CSVPrinter csvPrinter) throws IOException {
        csvPrinter.printRecord(
                "timestamp_utc",
                "worker_id",
                "client_id",
                "async",
                "success",
                "partition_count",
                "duration_ms",
                "error",
                "generation");
    }

    @Override
    protected void writeRow(final CSVPrinter csvPrinter, final CommitStat stat) throws IOException {
        csvPrinter.printRecord(
                formatInstant(stat.timestamp()),
                stat.workerId(),
                stat.clientId(),
                stat.async(),
                stat.success(),
                stat.partitionCount(),
                stat.durationMs(),
                stat.error(),
                stat.generation());
    }
}
