package com.example.kafkaconsumertest.execution;

import com.example.kafkaconsumertest.config.CommitMode;
import com.example.kafkaconsumertest.config.DelayDistribution;
import com.example.kafkaconsumertest.config.KafkaConsumerTestProperties;
import com.example.kafkaconsumertest.offset.CommitStrategy;
import com.example.kafkaconsumertest.processing.ProcessingDelayConfig;
import com.example.kafkaconsumertest.processing.ProcessingMode;
import com.example.kafkaconsumertest.processing.ProcessingScope;

/**
 * Maps configuration-layer enums to runtime package enums at execution boundaries.
 */
public final class ConfigurationBoundaryMapper {

    private ConfigurationBoundaryMapper() {
    }

    /**
     * Maps {@link CommitMode} to {@link CommitStrategy}.
     *
     * @param commitMode configured commit mode
     * @return offset commit strategy
     */
    public static CommitStrategy toCommitStrategy(final CommitMode commitMode) {
        return CommitStrategy.valueOf(commitMode.name());
    }

    /**
     * Maps configured processing properties to a delay generator configuration record.
     *
     * @param processing configured processing properties
     * @return processing delay configuration
     */
    public static ProcessingDelayConfig toProcessingDelayConfig(
            final KafkaConsumerTestProperties.ProcessingProperties processing) {
        final KafkaConsumerTestProperties.VariableDelayProperties variable = processing.getVariable();
        return new ProcessingDelayConfig(
                toProcessingMode(processing.getMode()),
                processing.getFixedDelay(),
                variable.getMin(),
                variable.getMax(),
                variable.getMean(),
                variable.getStdDev(),
                toDelayDistribution(variable.getDistribution()),
                variable.getSeed());
    }

    /**
     * Maps configured processing scope to the processing package enum.
     *
     * @param scope configured processing scope
     * @return processing scope
     */
    public static ProcessingScope toProcessingScope(
            final com.example.kafkaconsumertest.config.ProcessingScope scope) {
        return ProcessingScope.valueOf(scope.name());
    }

    private static ProcessingMode toProcessingMode(
            final com.example.kafkaconsumertest.config.ProcessingMode mode) {
        return ProcessingMode.valueOf(mode.name());
    }

    private static com.example.kafkaconsumertest.processing.DelayDistribution toDelayDistribution(
            final DelayDistribution distribution) {
        return distribution == null
                ? null
                : com.example.kafkaconsumertest.processing.DelayDistribution.valueOf(distribution.name());
    }
}
