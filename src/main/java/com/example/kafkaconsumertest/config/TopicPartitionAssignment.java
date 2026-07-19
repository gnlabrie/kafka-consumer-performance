package com.example.kafkaconsumertest.config;

/**
 * Explicit topic-partition assignment for {@link SubscriptionMode#ASSIGN}.
 */
public final class TopicPartitionAssignment {

    private String topic;
    private int partition;

    public String getTopic() {
        return topic;
    }

    public void setTopic(final String topic) {
        this.topic = topic;
    }

    public int getPartition() {
        return partition;
    }

    public void setPartition(final int partition) {
        this.partition = partition;
    }
}
