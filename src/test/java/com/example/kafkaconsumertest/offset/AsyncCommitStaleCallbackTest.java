package com.example.kafkaconsumertest.offset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class AsyncCommitStaleCallbackTest {

    private static final TopicPartition PARTITION = new TopicPartition("events", 0);

    @SuppressWarnings("unchecked")
    private KafkaConsumer<byte[], byte[]> consumer;

    private OffsetCommitter committer;

    @BeforeEach
    void setUp() {
        consumer = mock(KafkaConsumer.class);
        committer = new OffsetCommitter(consumer);
    }

    @Test
    void ignoresStaleAsyncCallbackAfterNewerCommit() {
        ArgumentCaptor<OffsetCommitCallback> callbackCaptor = ArgumentCaptor.forClass(OffsetCommitCallback.class);
        doAnswer(invocation -> null).when(consumer).commitAsync(any(), callbackCaptor.capture());

        AtomicInteger callbackInvocations = new AtomicInteger();
        Map<TopicPartition, OffsetAndMetadata> firstOffsets =
                Map.of(PARTITION, new OffsetAndMetadata(1L));
        Map<TopicPartition, OffsetAndMetadata> secondOffsets =
                Map.of(PARTITION, new OffsetAndMetadata(2L));

        committer.asyncCommit(firstOffsets, outcome -> callbackInvocations.incrementAndGet());
        OffsetCommitCallback firstCallback = callbackCaptor.getValue();

        committer.asyncCommit(secondOffsets, outcome -> callbackInvocations.incrementAndGet());
        OffsetCommitCallback secondCallback = callbackCaptor.getValue();

        firstCallback.onComplete(Map.of(PARTITION, new OffsetAndMetadata(1L)), null);
        secondCallback.onComplete(Map.of(PARTITION, new OffsetAndMetadata(2L)), null);

        assertThat(callbackInvocations).hasValue(1);
        assertThat(committer.currentGeneration()).isEqualTo(2L);
    }

    @Test
    void syncCommitRecordsSuccessAndFailure() {
        Map<TopicPartition, OffsetAndMetadata> offsets = Map.of(PARTITION, new OffsetAndMetadata(5L));

        CommitOutcome success = committer.syncCommit(offsets);
        assertThat(success.async()).isFalse();
        assertThat(success.success()).isTrue();
        assertThat(success.partitions()).containsExactly(PARTITION);
        assertThat(success.generation()).isEqualTo(1L);

        RuntimeException failure = new RuntimeException("commit failed");
        org.mockito.Mockito.doThrow(failure).when(consumer).commitSync(eq(offsets));

        CommitOutcome failedOutcome = committer.syncCommit(offsets);
        assertThat(failedOutcome.success()).isFalse();
        assertThat(failedOutcome.errorMessage()).isEqualTo("commit failed");
        assertThat(failedOutcome.generation()).isEqualTo(2L);
    }

    @Test
    void emptyOffsetsAreSkippedWithoutCallingConsumer() {
        CommitOutcome outcome = committer.syncCommit(Map.of());

        assertThat(outcome.success()).isTrue();
        assertThat(outcome.partitions()).isEmpty();
        verify(consumer, times(0)).commitSync(any(Map.class));
    }
}
