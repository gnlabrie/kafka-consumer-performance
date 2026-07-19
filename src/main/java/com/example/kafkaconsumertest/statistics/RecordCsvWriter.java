package com.example.kafkaconsumertest.statistics;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.BlockingQueue;
import org.apache.commons.csv.CSVPrinter;

/**
 * CSV writer for per-record statistics.
 */
public final class RecordCsvWriter extends CsvStatisticsWriter<RecordStat> {

    /**
     * Creates a record CSV writer.
     *
     * @param queue       record statistics queue
     * @param outputPath  destination CSV file
     */
    public RecordCsvWriter(final BlockingQueue<RecordStat> queue, final Path outputPath) {
        super(queue, outputPath, "record-csv-writer");
    }

    @Override
    protected void writeHeader(final CSVPrinter csvPrinter) throws IOException {
        csvPrinter.printRecord(
                "timestamp_utc",
                "worker_id",
                "client_id",
                "group_id",
                "topic",
                "partition",
                "offset",
                "kafka_timestamp_utc",
                "poll_started_utc",
                "poll_completed_utc",
                "processing_started_utc",
                "processing_completed_utc",
                "configured_delay_ms",
                "actual_delay_ms",
                "key_bytes",
                "value_bytes",
                "success",
                "error",
                "producer_created_at_epoch_ms",
                "producer_sequence",
                "producer_run_id",
                "e2e_latency_ms");
    }

    @Override
    protected void writeRow(final CSVPrinter csvPrinter, final RecordStat stat) throws IOException {
        csvPrinter.printRecord(
                formatInstant(stat.processingCompletedAt()),
                stat.workerId(),
                stat.clientId(),
                stat.groupId(),
                stat.topic(),
                stat.partition(),
                stat.offset(),
                formatInstant(stat.kafkaTimestamp()),
                formatInstant(stat.pollStartedAt()),
                formatInstant(stat.pollCompletedAt()),
                formatInstant(stat.processingStartedAt()),
                formatInstant(stat.processingCompletedAt()),
                stat.configuredDelayMs(),
                stat.actualDelayMs(),
                stat.keySize(),
                stat.valueSize(),
                stat.success(),
                stat.error(),
                stat.producerCreatedAtEpochMs().map(Object::toString).orElse(""),
                stat.producerSequence().map(Object::toString).orElse(""),
                stat.producerRunId().orElse(""),
                stat.endToEndLatencyMs().map(Object::toString).orElse(""));
    }
}
