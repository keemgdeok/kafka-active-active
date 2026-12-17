package io.github.keemgdeok.kafkaactiveactive.consume;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Objects;

import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;

public record ConsumerSettings(String topic, String groupId, Duration operationTimeout,
                               int maxBatchRecords, int maxCompletedEntries, long maxCompletedBytes,
                               int maxEventBytes, Duration replayTimeout, Duration dedupWindow,
                               Duration clockSkewBuffer) {
    public static final Duration DEFAULT_REPLAY_TIMEOUT = Duration.ofMinutes(2);
    public static final Duration DEFAULT_CLOCK_SKEW_BUFFER = Duration.ofMinutes(5);

    public ConsumerSettings(String topic, String groupId, Duration operationTimeout,
                            int maxBatchRecords, int maxCompletedEntries, long maxCompletedBytes,
                            int maxEventBytes) {
        this(topic, groupId, operationTimeout, maxBatchRecords, maxCompletedEntries, maxCompletedBytes,
                maxEventBytes, DEFAULT_REPLAY_TIMEOUT, null, DEFAULT_CLOCK_SKEW_BUFFER);
    }

    public ConsumerSettings(String topic, String groupId, Duration operationTimeout,
                            int maxBatchRecords, int maxCompletedEntries, long maxCompletedBytes,
                            int maxEventBytes, Duration replayTimeout) {
        this(topic, groupId, operationTimeout, maxBatchRecords, maxCompletedEntries, maxCompletedBytes,
                maxEventBytes, replayTimeout, null, DEFAULT_CLOCK_SKEW_BUFFER);
    }

    public ConsumerSettings {
        EventConstraints.validate(topic, maxEventBytes);
        Objects.requireNonNull(operationTimeout, "operationTimeout");
        Objects.requireNonNull(replayTimeout, "replayTimeout");
        Objects.requireNonNull(clockSkewBuffer, "clockSkewBuffer");
        if (groupId == null || groupId.isBlank() || groupId.length() > 200
                || !StandardCharsets.UTF_8.newEncoder().canEncode(groupId)
                || operationTimeout.compareTo(Duration.ofSeconds(1)) < 0
                || operationTimeout.compareTo(Duration.ofSeconds(30)) > 0
                || replayTimeout.toMillis() < 1
                || replayTimeout.compareTo(Duration.ofMinutes(5)) > 0
                || maxBatchRecords < 1 || maxBatchRecords > 1_000
                || maxCompletedEntries < 1 || maxCompletedBytes < 1) {
            throw new IllegalArgumentException(
                    "invalid consumer group, bounds, operation timeout (1..30s), or replay timeout (1ms..5min)");
        }
        if (clockSkewBuffer.isNegative() || clockSkewBuffer.compareTo(Duration.ofHours(24)) > 0) {
            throw new IllegalArgumentException("clockSkewBuffer must be between 0 and 24 hours");
        }
        if (dedupWindow != null && (dedupWindow.isNegative() || dedupWindow.isZero() || dedupWindow.toMillis() < 1)) {
            throw new IllegalArgumentException("dedupWindow must be positive when configured");
        }
    }

    public static ConsumerSettings defaults(String topic, String groupId) {
        return new ConsumerSettings(topic, groupId, Duration.ofSeconds(10), 100,
                1_000_000, 256L * 1024 * 1024, EventConstraints.DEFAULT_MAX_EVENT_BYTES);
    }

    public ConsumerSettings withDedupWindow(Duration dedupWindow) {
        return withDedupWindow(dedupWindow, clockSkewBuffer);
    }

    public ConsumerSettings withDedupWindow(Duration dedupWindow, Duration clockSkewBuffer) {
        return new ConsumerSettings(topic, groupId, operationTimeout, maxBatchRecords,
                maxCompletedEntries, maxCompletedBytes, maxEventBytes, replayTimeout,
                dedupWindow, clockSkewBuffer);
    }

    public RetentionMode retentionMode() {
        return dedupWindow == null ? RetentionMode.INFINITE : RetentionMode.FINITE_WINDOW;
    }

    public String completionTopic() { return "__kaa_completed_" + namespace(); }
    public String transactionalId(int partition) {
        if (partition < 0 || partition >= EventConstraints.MAX_PARTITION_COUNT) {
            throw new IllegalArgumentException("invalid partition");
        }
        return "kaa-" + namespace() + "-" + partition;
    }

    private String namespace() {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest((groupId + "\u0000" + topic).getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }
}
