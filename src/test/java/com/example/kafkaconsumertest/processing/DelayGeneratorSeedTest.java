package com.example.kafkaconsumertest.processing;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class DelayGeneratorSeedTest {

    private static final Duration MIN = Duration.ofMillis(1);
    private static final Duration MAX = Duration.ofMillis(100);
    private static final Duration MEAN = Duration.ofMillis(25);
    private static final Duration STD_DEV = Duration.ofMillis(5);
    private static final long SEED = 123456789L;
    private static final int SAMPLE_COUNT = 20;

    @Test
    void uniformGeneratorIsDeterministicWithSeed() {
        assertThat(sample(new UniformDelayGenerator(MIN, MAX, SEED)))
                .isEqualTo(sample(new UniformDelayGenerator(MIN, MAX, SEED)));
    }

    @Test
    void uniformGeneratorChangesWithDifferentSeed() {
        assertThat(sample(new UniformDelayGenerator(MIN, MAX, SEED)))
                .isNotEqualTo(sample(new UniformDelayGenerator(MIN, MAX, SEED + 1L)));
    }

    @Test
    void normalGeneratorIsDeterministicWithSeed() {
        assertThat(sample(new NormalDelayGenerator(MIN, MAX, MEAN, STD_DEV, SEED)))
                .isEqualTo(sample(new NormalDelayGenerator(MIN, MAX, MEAN, STD_DEV, SEED)));
    }

    @Test
    void normalGeneratorChangesWithDifferentSeed() {
        assertThat(sample(new NormalDelayGenerator(MIN, MAX, MEAN, STD_DEV, SEED)))
                .isNotEqualTo(sample(new NormalDelayGenerator(MIN, MAX, MEAN, STD_DEV, SEED + 1L)));
    }

    @Test
    void exponentialGeneratorIsDeterministicWithSeed() {
        assertThat(sample(new ExponentialDelayGenerator(MIN, MAX, MEAN, SEED)))
                .isEqualTo(sample(new ExponentialDelayGenerator(MIN, MAX, MEAN, SEED)));
    }

    @Test
    void exponentialGeneratorChangesWithDifferentSeed() {
        assertThat(sample(new ExponentialDelayGenerator(MIN, MAX, MEAN, SEED)))
                .isNotEqualTo(sample(new ExponentialDelayGenerator(MIN, MAX, MEAN, SEED + 1L)));
    }

    @Test
    void factoryCreatesDeterministicVariableGeneratorWithSeed() {
        final ProcessingDelayConfig config = new ProcessingDelayConfig(
                ProcessingMode.VARIABLE,
                null,
                MIN,
                MAX,
                MEAN,
                STD_DEV,
                DelayDistribution.NORMAL,
                SEED);
        final DelayGeneratorFactory factory = new DelayGeneratorFactory();

        assertThat(sample(factory.create(config))).isEqualTo(sample(factory.create(config)));
    }

    private static List<Duration> sample(final DelayGenerator generator) {
        final List<Duration> delays = new ArrayList<>(SAMPLE_COUNT);
        for (int index = 0; index < SAMPLE_COUNT; index++) {
            delays.add(generator.nextDelay());
        }
        return delays;
    }
}
