package com.example.kafkaconsumertest.statistics;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.BlockingQueue;
import org.apache.commons.csv.CSVPrinter;

/**
 * CSV writer for rebalance statistics.
 */
public final class RebalanceCsvWriter extends CsvStatisticsWriter<RebalanceStat> {

    /**
     * Creates a rebalance CSV writer.
     *
     * @param queue       rebalance statistics queue
     * @param outputPath  destination CSV file
     */
    public RebalanceCsvWriter(final BlockingQueue<RebalanceStat> queue, final Path outputPath) {
        super(queue, outputPath, "rebalance-csv-writer");
    }

    @Override
    protected void writeHeader(final CSVPrinter csvPrinter) throws IOException {
        csvPrinter.printRecord(
                "timestamp_utc",
                "worker_id",
                "client_id",
                "event_type",
                "partitions",
                "started_utc",
                "completed_utc",
                "duration_ms",
                "commit_on_revoke_success",
                "error");
    }

    @Override
    protected void writeRow(final CSVPrinter csvPrinter, final RebalanceStat stat) throws IOException {
        csvPrinter.printRecord(
                formatInstant(stat.timestamp()),
                stat.workerId(),
                stat.clientId(),
                stat.eventType(),
                stat.partitions(),
                formatInstant(stat.startedAt()),
                formatInstant(stat.completedAt()),
                stat.durationMs(),
                stat.commitOnRevokeSuccess().map(Object::toString).orElse(""),
                stat.error());
    }
}
