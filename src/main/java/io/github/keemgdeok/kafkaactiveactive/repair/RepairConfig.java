package io.github.keemgdeok.kafkaactiveactive.repair;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Objects;
import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;

public record RepairConfig(String topic, Duration runTimeout, Duration interval,
                           int maxIndexEntries, long maxIndexBytes, int maxEventBytes,
                           RetentionMode retentionMode) {
    public RepairConfig(String topic, Duration runTimeout, Duration interval,
                        int maxIndexEntries, long maxIndexBytes, int maxEventBytes) {
        this(topic, runTimeout, interval, maxIndexEntries, maxIndexBytes, maxEventBytes, RetentionMode.INFINITE);
    }

    public RepairConfig {
        EventConstraints.validate(topic, maxEventBytes);
        Objects.requireNonNull(retentionMode, "retentionMode");
        for (Duration value : new Duration[] {runTimeout, interval}) {
            Objects.requireNonNull(value, "duration");
            if (value.toMillis() < 1 || value.compareTo(Duration.ofDays(1)) > 0) {
                throw new IllegalArgumentException("durations must be 1ms..1day");
            }
        }
        if (maxIndexEntries < 1 || maxIndexBytes < 1) {
            throw new IllegalArgumentException("index limits must be positive");
        }
    }

    public static RepairConfig defaults(String topic) {
        return new RepairConfig(topic, Duration.ofMinutes(5), Duration.ofSeconds(30),
                1_000_000, 256L * 1024 * 1024, EventConstraints.DEFAULT_MAX_EVENT_BYTES, RetentionMode.INFINITE);
    }

    public RepairConfig withRetentionMode(RetentionMode mode) {
        return new RepairConfig(topic, runTimeout, interval, maxIndexEntries, maxIndexBytes, maxEventBytes, mode);
    }

    public String watermarkTopic() {
        try {
            return "__kaa_repair_watermark_" + HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(topic.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }
}
