package com.example.kafkaconsumertest.summary;

import java.io.PrintStream;

/**
 * Writes a human-readable run summary to the console.
 */
public final class ConsoleSummaryWriter {

    private ConsoleSummaryWriter() {
    }

    /**
     * Prints a run summary to standard output.
     *
     * @param summary run summary
     */
    public static void write(final RunSummary summary) {
        write(summary, System.out);
    }

    /**
     * Prints a run summary to the provided stream.
     *
     * @param summary run summary
     * @param out     output stream
     */
    public static void write(final RunSummary summary, final PrintStream out) {
        out.println("Kafka Consumer Test Run Summary");
        out.println("================================");
        out.println("Status: " + summary.status());
        out.println("Started: " + summary.startedAt());
        out.println("Completed: " + summary.completedAt());
        out.println("Duration: " + summary.duration());
        out.println();
        out.println("Records");
        out.println("  Received: " + summary.global().received());
        out.println("  Processed: " + summary.global().processed());
        out.println("  Failed: " + summary.global().failed());
        out.println("  Bytes: " + summary.global().bytes());
        out.println("  Throughput: "
                + String.format("%.2f records/s, %.2f bytes/s", summary.recordsPerSecond(), summary.bytesPerSecond()));
        out.println();
        out.println("Processing latency (ms)");
        out.println("  Samples: " + summary.processingLatency().sampleCount());
        out.println("  p50: " + summary.processingLatency().p50Ms());
        out.println("  p95: " + summary.processingLatency().p95Ms());
        out.println("  p99: " + summary.processingLatency().p99Ms());
        out.println("  max: " + summary.processingLatency().maxMs());
        out.println();
        out.println("Polls: " + summary.pollCount() + " (empty: " + summary.emptyPollCount() + ")");
        out.println("Commits: " + summary.commitCount()
                + " (success: " + summary.successfulCommitCount()
                + ", failed: " + summary.failedCommitCount() + ")");
        out.println("Rebalances: " + summary.rebalanceCounts());
        out.println();
        out.println("Dropped statistics: " + summary.droppedStatistics());
        if (!summary.reconciliationIssues().isEmpty()) {
            out.println();
            out.println("Reconciliation issues:");
            summary.reconciliationIssues().forEach(issue -> out.println("  - " + issue));
        }
        out.println();
        out.println("Output files:");
        summary.outputFiles().forEach((name, path) -> out.println("  " + name + ": " + path));
    }
}
