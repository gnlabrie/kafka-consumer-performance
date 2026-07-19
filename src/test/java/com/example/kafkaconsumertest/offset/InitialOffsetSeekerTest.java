package com.example.kafkaconsumertest.offset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.example.kafkaconsumertest.config.InitialOffsetPosition;

import java.util.List;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class InitialOffsetSeekerTest {

    private static final TopicPartition PARTITION_ZERO = new TopicPartition("topic-a", 0);
    private static final TopicPartition PARTITION_ONE = new TopicPartition("topic-a", 1);

    @Mock
    private KafkaConsumer<byte[], byte[]> consumer;

    @Test
    void committedPolicyDoesNotSeek() {
        final InitialOffsetSeeker seeker = new InitialOffsetSeeker(InitialOffsetPosition.COMMITTED);

        seeker.applyIfNeeded(consumer, List.of(PARTITION_ZERO));

        verify(consumer, never()).seekToBeginning(org.mockito.ArgumentMatchers.any());
        verify(consumer, never()).seekToEnd(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void earliestSeeksOnlyOncePerPartition() {
        final InitialOffsetSeeker seeker = new InitialOffsetSeeker(InitialOffsetPosition.EARLIEST);

        seeker.applyIfNeeded(consumer, List.of(PARTITION_ZERO, PARTITION_ONE));
        seeker.applyIfNeeded(consumer, List.of(PARTITION_ZERO));

        verify(consumer).seekToBeginning(List.of(PARTITION_ZERO, PARTITION_ONE));
        verify(consumer, never()).seekToEnd(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void latestSeeksToEndForNewlySeenPartitions() {
        final InitialOffsetSeeker seeker = new InitialOffsetSeeker(InitialOffsetPosition.LATEST);

        seeker.applyIfNeeded(consumer, List.of(PARTITION_ZERO));
        seeker.applyIfNeeded(consumer, List.of(PARTITION_ONE));

        verify(consumer).seekToEnd(List.of(PARTITION_ZERO));
        verify(consumer).seekToEnd(List.of(PARTITION_ONE));
        verify(consumer, never()).seekToBeginning(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void sharedSeekerDoesNotReseekAfterAnotherWorkerPositionedPartition() {
        final InitialOffsetSeeker seeker = new InitialOffsetSeeker(InitialOffsetPosition.EARLIEST);
        @SuppressWarnings("unchecked")
        final KafkaConsumer<byte[], byte[]> otherConsumer = mock(KafkaConsumer.class);

        seeker.applyIfNeeded(consumer, List.of(PARTITION_ZERO));
        seeker.applyIfNeeded(otherConsumer, List.of(PARTITION_ZERO));

        verify(consumer).seekToBeginning(List.of(PARTITION_ZERO));
        verify(otherConsumer, never()).seekToBeginning(org.mockito.ArgumentMatchers.any());
        assertThat(seeker.initialPosition()).isEqualTo(InitialOffsetPosition.EARLIEST);
    }
}
