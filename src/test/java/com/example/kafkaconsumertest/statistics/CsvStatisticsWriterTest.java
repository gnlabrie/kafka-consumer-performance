package com.example.kafkaconsumertest.statistics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CsvStatisticsWriterTest {

    @TempDir
    Path tempDir;

    @Test
    void writersProduceExpectedHeadersAndRows() throws IOException {
        final ArrayBlockingQueue<RecordStat> recordQueue = new ArrayBlockingQueue<>(10);
        final ArrayBlockingQueue<PollStat> pollQueue = new ArrayBlockingQueue<>(10);
        final ArrayBlockingQueue<CommitStat> commitQueue = new ArrayBlockingQueue<>(10);
        final ArrayBlockingQueue<RebalanceStat> rebalanceQueue = new ArrayBlockingQueue<>(10);

        final Path recordsPath = tempDir.resolve("records.csv");
        final Path pollsPath = tempDir.resolve("polls.csv");
        final Path commitsPath = tempDir.resolve("commits.csv");
        final Path rebalancesPath = tempDir.resolve("rebalances.csv");

        final RecordCsvWriter recordWriter = new RecordCsvWriter(recordQueue, recordsPath);
        final PollCsvWriter pollWriter = new PollCsvWriter(pollQueue, pollsPath);
        final CommitCsvWriter commitWriter = new CommitCsvWriter(commitQueue, commitsPath);
        final RebalanceCsvWriter rebalanceWriter = new RebalanceCsvWriter(rebalanceQueue, rebalancesPath);

        recordWriter.start();
        pollWriter.start();
        commitWriter.start();
        rebalanceWriter.start();

        final Instant timestamp = Instant.parse("2026-07-18T12:00:00Z");
        recordQueue.offer(new RecordStat(
                1,
                "client-1",
                "group-a",
                "topic-a",
                2,
                100L,
                timestamp,
                timestamp,
                timestamp,
                timestamp,
                timestamp,
                5L,
                6L,
                3,
                7,
                true,
                "",
                Optional.of(1_700_000_000_000L),
                Optional.of(42L),
                Optional.of("run-1"),
                Optional.of(15L)));
        pollQueue.offer(new PollStat(1, "client-1", timestamp, timestamp, 12L, 3, false));
        commitQueue.offer(new CommitStat(1, "client-1", false, true, 2, 4L, "", 1L, timestamp));
        rebalanceQueue.offer(new RebalanceStat(
                1,
                "client-1",
                com.example.kafkaconsumertest.rebalance.RebalanceEventType.ASSIGNED,
                "topic-a:0,topic-a:1",
                timestamp,
                timestamp,
                8L,
                Optional.empty(),
                "",
                timestamp));

        recordWriter.stopAndFlush();
        pollWriter.stopAndFlush();
        commitWriter.stopAndFlush();
        rebalanceWriter.stopAndFlush();

        await().atMost(Duration.ofSeconds(2)).until(() -> Files.size(recordsPath) > 0);

        final List<String> recordLines = Files.readAllLines(recordsPath);
        final List<String> pollLines = Files.readAllLines(pollsPath);
        final List<String> commitLines = Files.readAllLines(commitsPath);
        final List<String> rebalanceLines = Files.readAllLines(rebalancesPath);

        assertThat(recordLines.get(0)).isEqualTo(
                "timestamp_utc,worker_id,client_id,group_id,topic,partition,offset,"
                        + "kafka_timestamp_utc,poll_started_utc,poll_completed_utc,processing_started_utc,"
                        + "processing_completed_utc,configured_delay_ms,actual_delay_ms,key_bytes,value_bytes,"
                        + "success,error,producer_created_at_epoch_ms,producer_sequence,producer_run_id,e2e_latency_ms");
        assertThat(recordLines.get(1)).contains(
                "2026-07-18T12:00:00Z,1,client-1,group-a,topic-a,2,100,2026-07-18T12:00:00Z");
        assertThat(recordLines.get(1)).contains("1700000000000,42,run-1,15");

        assertThat(pollLines.get(0)).isEqualTo(
                "timestamp_utc,worker_id,client_id,poll_started_utc,poll_completed_utc,duration_ms,record_count,empty");
        assertThat(pollLines.get(1)).isEqualTo(
                "2026-07-18T12:00:00Z,1,client-1,2026-07-18T12:00:00Z,2026-07-18T12:00:00Z,12,3,false");

        assertThat(commitLines.get(0)).isEqualTo(
                "timestamp_utc,worker_id,client_id,async,success,partition_count,duration_ms,error,generation");
        assertThat(commitLines.get(1)).isEqualTo(
                "2026-07-18T12:00:00Z,1,client-1,false,true,2,4,,1");

        assertThat(rebalanceLines.get(0)).isEqualTo(
                "timestamp_utc,worker_id,client_id,event_type,partitions,started_utc,completed_utc,"
                        + "duration_ms,commit_on_revoke_success,error");
        assertThat(rebalanceLines.get(1)).isEqualTo(
                "2026-07-18T12:00:00Z,1,client-1,ASSIGNED,\"topic-a:0,topic-a:1\",2026-07-18T12:00:00Z,"
                        + "2026-07-18T12:00:00Z,8,,");
    }
}
