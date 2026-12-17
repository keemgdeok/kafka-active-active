package io.github.keemgdeok.kafkaactiveactive.consume;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Objects;

import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;

public record ConsumerSettings(String topic, String groupId, Duration operationTimeout,
                               int maxBatchRecords, int maxCompletedEntries, long maxCompletedBytes,
                               int maxEventBytes, Duration replayTimeout) {
    public static final Duration DEFAULT_REPLAY_TIMEOUT = Duration.ofMinutes(2);

    public ConsumerSettings(String topic, String groupId, Duration operationTimeout,
                            int maxBatchRecords, int maxCompletedEntries, long maxCompletedBytes,
                            int maxEventBytes) {
        this(topic, groupId, operationTimeout, maxBatchRecords, maxCompletedEntries, maxCompletedBytes,
                maxEventBytes, DEFAULT_REPLAY_TIMEOUT);
    }

    public ConsumerSettings {
        EventConstraints.validate(topic, maxEventBytes);
        Objects.requireNonNull(operationTimeout, "operationTimeout");
        Objects.requireNonNull(replayTimeout, "replayTimeout");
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
    }

    public static ConsumerSettings defaults(String topic, String groupId) {
        return new ConsumerSettings(topic, groupId, Duration.ofSeconds(10), 100,
                1_000_000, 256L * 1024 * 1024, EventConstraints.DEFAULT_MAX_EVENT_BYTES);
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
