package com.example.kafkaconsumertest.statistics;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.BlockingQueue;
import org.apache.commons.csv.CSVPrinter;

/**
 * CSV writer for poll-cycle statistics.
 */
public final class PollCsvWriter extends CsvStatisticsWriter<PollStat> {

    /**
     * Creates a poll CSV writer.
     *
     * @param queue       poll statistics queue
     * @param outputPath  destination CSV file
     */
    public PollCsvWriter(final BlockingQueue<PollStat> queue, final Path outputPath) {
        super(queue, outputPath, "poll-csv-writer");
    }

    @Override
    protected void writeHeader(final CSVPrinter csvPrinter) throws IOException {
        csvPrinter.printRecord(
                "timestamp_utc",
                "worker_id",
                "client_id",
                "poll_started_utc",
                "poll_completed_utc",
                "duration_ms",
                "record_count",
                "empty");
    }

    @Override
    protected void writeRow(final CSVPrinter csvPrinter, final PollStat stat) throws IOException {
        csvPrinter.printRecord(
                formatInstant(stat.pollCompletedAt()),
                stat.workerId(),
                stat.clientId(),
                formatInstant(stat.pollStartedAt()),
                formatInstant(stat.pollCompletedAt()),
                stat.durationMs(),
                stat.recordCount(),
                stat.empty());
    }
}
