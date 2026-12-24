package io.github.keemgdeok.kafkaactiveactive.repair;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Generation-scoped repair convergence watermark for a single partition across two Kafka logs.
 *
 * <p>Log identities are canonicalized lexicographically by {@code (clusterId, topicId)} so that
 * running repair or group transitions in either direction ({@code A -> B} or {@code B -> A}) reads
 * and updates the exact same watermark record.
 */
record RepairWatermark(String firstClusterId, String firstTopicId,
                       String secondClusterId, String secondTopicId,
                       int partition, long firstEnd, long secondEnd,
                       int firstEpoch, int secondEpoch, long verifiedAtMillis) {
    static final byte VERSION_1 = 1;
    static final int VALUE_BYTES = 37;

    RepairWatermark {
        Objects.requireNonNull(firstClusterId, "firstClusterId");
        Objects.requireNonNull(firstTopicId, "firstTopicId");
        Objects.requireNonNull(secondClusterId, "secondClusterId");
        Objects.requireNonNull(secondTopicId, "secondTopicId");
        if (partition < 0 || partition >= EventConstraints.MAX_PARTITION_COUNT
                || firstEnd < 0 || secondEnd < 0 || firstEpoch < 0 || secondEpoch < 0 || verifiedAtMillis < 0) {
            throw new IllegalArgumentException("invalid repair watermark");
        }
    }

    static RepairWatermark of(RepairReport.LogBoundary a, RepairReport.LogBoundary b,
                              int partition, long verifiedAtMillis) {
        var boundA = a.partitions().get(partition);
        var boundB = b.partitions().get(partition);
        if (isFirstCanonical(a, b)) {
            return new RepairWatermark(a.clusterId(), a.topicId(), b.clusterId(), b.topicId(),
                    partition, boundA.end(), boundB.end(), boundA.leaderEpoch(), boundB.leaderEpoch(),
                    verifiedAtMillis);
        }
        return new RepairWatermark(b.clusterId(), b.topicId(), a.clusterId(), a.topicId(),
                partition, boundB.end(), boundA.end(), boundB.leaderEpoch(), boundA.leaderEpoch(),
                verifiedAtMillis);
    }

    static boolean isFirstCanonical(RepairReport.LogBoundary a, RepairReport.LogBoundary b) {
        int cmp = a.clusterId().compareTo(b.clusterId());
        if (cmp != 0) { return cmp < 0; }
        return a.topicId().compareTo(b.topicId()) <= 0;
    }

    static byte[] keyBytes(RepairReport.LogBoundary a, RepairReport.LogBoundary b, int partition) {
        RepairReport.LogBoundary first = isFirstCanonical(a, b) ? a : b;
        RepairReport.LogBoundary second = (first == a) ? b : a;
        return keyBytes(first.clusterId(), first.topicId(), second.clusterId(), second.topicId(), partition);
    }

    static byte[] keyBytes(String firstClusterId, String firstTopicId,
                           String secondClusterId, String secondTopicId, int partition) {
        return (firstClusterId + "\u0000" + firstTopicId + "\u0000"
                + secondClusterId + "\u0000" + secondTopicId + "\u0000" + partition)
                .getBytes(StandardCharsets.UTF_8);
    }

    OffsetAndMetadata positionFor(RepairReport.LogBoundary side) {
        if (firstClusterId.equals(side.clusterId()) && firstTopicId.equals(side.topicId())) {
            return new OffsetAndMetadata(firstEnd, Optional.of(firstEpoch), "");
        }
        if (secondClusterId.equals(side.clusterId()) && secondTopicId.equals(side.topicId())) {
            return new OffsetAndMetadata(secondEnd, Optional.of(secondEpoch), "");
        }
        throw new IllegalArgumentException("watermark does not match log identity: " + side.clusterId());
    }

    ProducerRecord<byte[], byte[]> record(String watermarkTopic) {
        byte[] key = keyBytes(firstClusterId, firstTopicId, secondClusterId, secondTopicId, partition);
        byte[] value = ByteBuffer.allocate(VALUE_BYTES)
                .put(VERSION_1)
                .putInt(partition)
                .putLong(firstEnd)
                .putLong(secondEnd)
                .putInt(firstEpoch)
                .putInt(secondEpoch)
                .putLong(verifiedAtMillis)
                .array();
        return new ProducerRecord<>(watermarkTopic, partition, key, value);
    }

    static RepairWatermark decodeIfMatching(ConsumerRecord<byte[], byte[]> record,
                                            RepairReport.LogBoundary a, RepairReport.LogBoundary b,
                                            int partitionCount) {
        int partition = record.partition();
        if (partition < 0 || partition >= partitionCount) {
            throw new RepairException(RepairException.Reason.LOG_CHANGED, "invalid watermark partition: " + partition);
        }
        byte[] expectedKey = keyBytes(a, b, partition);
        if (record.key() == null || !Arrays.equals(record.key(), expectedKey)) {
            return null;
        }
        byte[] value = record.value();
        if (value == null || value.length != VALUE_BYTES) {
            throw new RepairException(RepairException.Reason.LOG_CHANGED, "corrupt or tombstoned repair watermark");
        }
        var buffer = ByteBuffer.wrap(value);
        byte version = buffer.get();
        if (version != VERSION_1) {
            throw new RepairException(RepairException.Reason.LOG_CHANGED, "unsupported repair watermark version: " + version);
        }
        int encodedPartition = buffer.getInt();
        long firstEnd = buffer.getLong();
        long secondEnd = buffer.getLong();
        int firstEpoch = buffer.getInt();
        int secondEpoch = buffer.getInt();
        long verifiedAt = buffer.getLong();
        if (encodedPartition != partition || firstEnd < 0 || secondEnd < 0
                || firstEpoch < 0 || secondEpoch < 0 || verifiedAt < 0) {
            throw new RepairException(RepairException.Reason.LOG_CHANGED, "invalid repair watermark contents");
        }
        RepairReport.LogBoundary first = isFirstCanonical(a, b) ? a : b;
        RepairReport.LogBoundary second = (first == a) ? b : a;
        return new RepairWatermark(first.clusterId(), first.topicId(), second.clusterId(), second.topicId(),
                partition, firstEnd, secondEnd, firstEpoch, secondEpoch, verifiedAt);
    }
}
