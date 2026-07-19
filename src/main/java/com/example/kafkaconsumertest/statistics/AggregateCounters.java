package com.example.kafkaconsumertest.statistics;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe aggregate counters at global, worker, topic, and partition scopes.
 */
public final class AggregateCounters {

    private final MutableCounter global = new MutableCounter();
    private final ConcurrentMap<Integer, MutableCounter> workers = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, MutableCounter> topics = new ConcurrentHashMap<>();
    private final ConcurrentMap<PartitionKey, MutableCounter> partitions = new ConcurrentHashMap<>();

    /**
     * Records a received record at all aggregation scopes.
     *
     * @param workerId   worker identifier
     * @param topic      record topic
     * @param partition  record partition
     * @param keyBytes   serialized key size
     * @param valueBytes serialized value size
     */
    public void recordReceived(
            final int workerId,
            final String topic,
            final int partition,
            final int keyBytes,
            final int valueBytes) {
        final long bytes = keyBytes + valueBytes;
        global.received.incrementAndGet();
        global.bytes.addAndGet(bytes);
        counterForWorker(workerId).received.incrementAndGet();
        counterForWorker(workerId).bytes.addAndGet(bytes);
        counterForTopic(topic).received.incrementAndGet();
        counterForTopic(topic).bytes.addAndGet(bytes);
        counterForPartition(topic, partition).received.incrementAndGet();
        counterForPartition(topic, partition).bytes.addAndGet(bytes);
    }

    /**
     * Records a successfully processed record at all aggregation scopes.
     *
     * @param workerId   worker identifier
     * @param topic      record topic
     * @param partition  record partition
     */
    public void recordProcessed(final int workerId, final String topic, final int partition) {
        global.processed.incrementAndGet();
        counterForWorker(workerId).processed.incrementAndGet();
        counterForTopic(topic).processed.incrementAndGet();
        counterForPartition(topic, partition).processed.incrementAndGet();
    }

    /**
     * Records a failed record at all aggregation scopes.
     *
     * @param workerId   worker identifier
     * @param topic      record topic
     * @param partition  record partition
     */
    public void recordFailed(final int workerId, final String topic, final int partition) {
        global.failed.incrementAndGet();
        counterForWorker(workerId).failed.incrementAndGet();
        counterForTopic(topic).failed.incrementAndGet();
        counterForPartition(topic, partition).failed.incrementAndGet();
    }

    /**
     * @return immutable global counter snapshot
     */
    public CounterSnapshot globalSnapshot() {
        return global.snapshot();
    }

    /**
     * @return immutable worker counter snapshots keyed by worker id
     */
    public ConcurrentMap<Integer, CounterSnapshot> workerSnapshots() {
        final ConcurrentMap<Integer, CounterSnapshot> snapshots = new ConcurrentHashMap<>();
        workers.forEach((workerId, counter) -> snapshots.put(workerId, counter.snapshot()));
        return snapshots;
    }

    /**
     * @return immutable topic counter snapshots keyed by topic name
     */
    public ConcurrentMap<String, CounterSnapshot> topicSnapshots() {
        final ConcurrentMap<String, CounterSnapshot> snapshots = new ConcurrentHashMap<>();
        topics.forEach((topic, counter) -> snapshots.put(topic, counter.snapshot()));
        return snapshots;
    }

    /**
     * @return immutable partition counter snapshots keyed by topic and partition
     */
    public ConcurrentMap<PartitionKey, CounterSnapshot> partitionSnapshots() {
        final ConcurrentMap<PartitionKey, CounterSnapshot> snapshots = new ConcurrentHashMap<>();
        partitions.forEach((key, counter) -> snapshots.put(key, counter.snapshot()));
        return snapshots;
    }

    private MutableCounter counterForWorker(final int workerId) {
        return workers.computeIfAbsent(workerId, ignored -> new MutableCounter());
    }

    private MutableCounter counterForTopic(final String topic) {
        return topics.computeIfAbsent(topic, ignored -> new MutableCounter());
    }

    private MutableCounter counterForPartition(final String topic, final int partition) {
        return partitions.computeIfAbsent(new PartitionKey(topic, partition), ignored -> new MutableCounter());
    }

    /**
     * Topic-partition key for partition-scoped counters.
     *
     * @param topic      topic name
     * @param partition  partition number
     */
    public record PartitionKey(String topic, int partition) {
    }

    /**
     * Immutable counter values for one aggregation scope.
     *
     * @param received   records received
     * @param processed  records processed successfully
     * @param failed     records that failed processing
     * @param bytes      total key and value bytes received
     */
    public record CounterSnapshot(long received, long processed, long failed, long bytes) {
    }

    private static final class MutableCounter {

        private final AtomicLong received = new AtomicLong();
        private final AtomicLong processed = new AtomicLong();
        private final AtomicLong failed = new AtomicLong();
        private final AtomicLong bytes = new AtomicLong();

        private CounterSnapshot snapshot() {
            return new CounterSnapshot(
                    received.get(),
                    processed.get(),
                    failed.get(),
                    bytes.get());
        }
    }
}
