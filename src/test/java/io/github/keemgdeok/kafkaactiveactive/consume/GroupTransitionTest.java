package io.github.keemgdeok.kafkaactiveactive.consume;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;

import org.junit.jupiter.api.Test;

class GroupTransitionTest {
    @Test void raisedConsumerLimitsAlsoRaiseTheRepairLimits() {
        var repair = GroupTransition.repairConfig(settings(5_000_000, 2L << 30));
        assertEquals(5_000_000, repair.maxIndexEntries());
        assertEquals(2L << 30, repair.maxIndexBytes());
    }

    @Test void smallerConsumerLimitsKeepTheRepairDefaults() {
        var repair = GroupTransition.repairConfig(settings(100, 1_000));
        assertEquals(1_000_000, repair.maxIndexEntries());
        assertEquals(256L * 1024 * 1024, repair.maxIndexBytes());
    }

    private static ConsumerSettings settings(int entries, long bytes) {
        return new ConsumerSettings("events", "group", Duration.ofSeconds(5), 100, entries, bytes, 1_024);
    }
}
