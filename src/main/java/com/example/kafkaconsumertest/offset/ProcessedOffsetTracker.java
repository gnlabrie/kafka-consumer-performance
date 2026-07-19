package com.example.kafkaconsumertest.offset;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Tracks the highest successfully processed offset per partition for one worker.
 *
 * <p>Instances are thread-confined: each worker owns its tracker and all access occurs on the
 * worker thread. No synchronization is required.
 */
public final class ProcessedOffsetTracker {

    private final Map<TopicPartition, Long> highestProcessedByPartition = new HashMap<>();

    /**
     * Records a successfully processed record offset for a partition.
     *
     * @param topicPartition partition that was processed
     * @param offset         record offset that completed processing
     */
    public void markProcessed(final TopicPartition topicPartition, final long offset) {
        highestProcessedByPartition.merge(topicPartition, offset, Math::max);
    }

    /**
     * Returns commit offsets as the next offset after the highest processed record per partition.
     *
     * @return map suitable for {@link org.apache.kafka.clients.consumer.KafkaConsumer#commitSync}
     *         or {@link org.apache.kafka.clients.consumer.KafkaConsumer#commitAsync}; empty when
     *         nothing has been processed
     */
    public Map<TopicPartition, OffsetAndMetadata> offsetsToCommit() {
        final Map<TopicPartition, OffsetAndMetadata> commitOffsets = new HashMap<>();
        highestProcessedByPartition.forEach((topicPartition, highestOffset) ->
                commitOffsets.put(topicPartition, new OffsetAndMetadata(highestOffset + 1)));
        return commitOffsets;
    }

    /**
     * Clears tracked offsets for revoked or lost partitions.
     *
     * @param partitions partitions whose processed offsets should be discarded
     */
    public void clear(final Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            highestProcessedByPartition.remove(partition);
        }
    }
}
