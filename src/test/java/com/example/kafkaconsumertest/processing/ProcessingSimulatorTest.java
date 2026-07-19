package com.example.kafkaconsumertest.processing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class ProcessingSimulatorTest {

    @Test
    void processRecordReturnsConfiguredDelayAndMeasuredDuration() throws Exception {
        final DelayGenerator delayGenerator = new FixedDelayGenerator(Duration.ofMillis(15));
        final InterruptibleSleeper sleeper = mock(InterruptibleSleeper.class);
        doAnswer(invocation -> {
            Thread.sleep(5L);
            return null;
        }).when(sleeper).sleep(any(Duration.class));

        final ProcessingSimulator simulator = new ProcessingSimulator(ProcessingScope.PER_RECORD);
        final ProcessingResult result = simulator.processRecord(delayGenerator, sleeper);

        assertThat(result.configuredDelay()).isEqualTo(Duration.ofMillis(15));
        assertThat(result.actualDuration()).isGreaterThanOrEqualTo(Duration.ofMillis(5));
        assertThat(result.success()).isTrue();
        assertThat(result.error()).isEmpty();
        verify(sleeper).sleep(Duration.ofMillis(15));
    }

    @Test
    void processBatchUsesSingleConfiguredDelay() throws Exception {
        final DelayGenerator delayGenerator = new FixedDelayGenerator(Duration.ofMillis(30));
        final InterruptibleSleeper sleeper = mock(InterruptibleSleeper.class);
        final ProcessingSimulator simulator = new ProcessingSimulator(ProcessingScope.PER_BATCH);

        final ProcessingResult result = simulator.processBatch(delayGenerator, sleeper);

        assertThat(result.configuredDelay()).isEqualTo(Duration.ofMillis(30));
        assertThat(result.success()).isTrue();
        assertThat(result.error()).isEmpty();
        verify(sleeper).sleep(Duration.ofMillis(30));
    }

    @Test
    void processRecordMarksFailureWhenSleepIsInterrupted() throws Exception {
        final DelayGenerator delayGenerator = new FixedDelayGenerator(Duration.ofMillis(10));
        final InterruptibleSleeper sleeper = mock(InterruptibleSleeper.class);
        doThrow(new InterruptedException()).when(sleeper).sleep(any(Duration.class));

        final ProcessingSimulator simulator = new ProcessingSimulator(ProcessingScope.PER_RECORD);
        final ProcessingResult result = simulator.processRecord(delayGenerator, sleeper);

        assertThat(result.configuredDelay()).isEqualTo(Duration.ofMillis(10));
        assertThat(result.success()).isFalse();
        assertThat(result.error()).contains("interrupted");
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        Thread.interrupted();
    }

    @Test
    void noDelayProcessingCompletesImmediately() throws Exception {
        final DelayGenerator delayGenerator = NoDelayGenerator.INSTANCE;
        final InterruptibleSleeper sleeper = mock(InterruptibleSleeper.class);
        final ProcessingSimulator simulator = new ProcessingSimulator(ProcessingScope.PER_RECORD);

        final ProcessingResult result = simulator.processRecord(delayGenerator, sleeper);

        assertThat(result.configuredDelay()).isEqualTo(Duration.ZERO);
        assertThat(result.actualDuration()).isGreaterThanOrEqualTo(Duration.ZERO);
        assertThat(result.success()).isTrue();
        verify(sleeper).sleep(Duration.ZERO);
    }

    @Test
    void interruptibleSleeperReturnsImmediatelyForZeroDelay() throws Exception {
        final InterruptibleSleeper sleeper = new InterruptibleSleeper();
        final long startNanos = System.nanoTime();

        sleeper.sleep(Duration.ZERO);

        assertThat(System.nanoTime() - startNanos).isLessThan(Duration.ofMillis(5).toNanos());
    }

    @Test
    void interruptibleSleeperPropagatesInterruptStatus() {
        final InterruptibleSleeper sleeper = new InterruptibleSleeper();
        final Thread sleeperThread = new Thread(() -> {
            try {
                sleeper.sleep(Duration.ofSeconds(30));
            } catch (InterruptedException exception) {
                // expected
            }
        }, "interruptible-sleeper-test");
        sleeperThread.start();

        sleeperThread.interrupt();
        try {
            sleeperThread.join(Duration.ofSeconds(2).toMillis());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }

        assertThat(sleeperThread.isAlive()).isFalse();
    }
}
