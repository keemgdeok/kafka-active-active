package io.github.keemgdeok.kafkaactiveactive.consume;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;

record CompletionMarker(String id, int partition, byte[] hash, long completedAtMillis) {
    static final long NO_TIMESTAMP = -1L;
    static final int V1_BYTES = 37;
    static final int V2_BYTES = 45;

    CompletionMarker(String id, int partition, byte[] hash) {
        this(id, partition, hash, NO_TIMESTAMP);
    }

    CompletionMarker {
        hash = hash.clone();
        if (completedAtMillis < NO_TIMESTAMP) {
            throw new IllegalArgumentException("completedAtMillis must be >= 0 or -1");
        }
    }

    @Override public byte[] hash() { return hash.clone(); }

    boolean hasTimestamp() { return completedAtMillis >= 0L; }

    boolean isExpired(long cutoffMillis) {
        return completedAtMillis >= 0L && completedAtMillis < cutoffMillis;
    }

    CompletionMarker withCompletedAt(long completedAtMillis) {
        if (completedAtMillis < 0L) {
            throw new IllegalArgumentException("completedAtMillis must be >= 0");
        }
        return new CompletionMarker(id, partition, hash, completedAtMillis);
    }

    boolean matches(CompletionMarker other) {
        return partition == other.partition && Arrays.equals(hash, other.hash);
    }

    IllegalStateException conflict() {
        return new IllegalStateException("completed event ID has a different key or payload: id=" + id
                + ", partition=" + partition);
    }

    static CompletionMarker event(ConsumerRecord<byte[], byte[]> record, int maxBytes) {
        return event(record, maxBytes, EventConstraints.DEFAULT_PARTITION_COUNT);
    }

    static CompletionMarker event(ConsumerRecord<byte[], byte[]> record, int maxBytes, int partitionCount) {
        var identity = EventCodec.identity(record, maxBytes, partitionCount);
        return new CompletionMarker(identity.id(), record.partition(), identity.hash(), NO_TIMESTAMP);
    }

    static CompletionMarker decode(ConsumerRecord<byte[], byte[]> record, int maxBytes) {
        return decode(record, maxBytes, EventConstraints.DEFAULT_PARTITION_COUNT);
    }

    static CompletionMarker decode(ConsumerRecord<byte[], byte[]> record, int maxBytes, int partitionCount) {
        return decodeEntry(record, maxBytes, partitionCount, false).marker();
    }

    static Decoded decodeEntry(ConsumerRecord<byte[], byte[]> record, int maxBytes,
                               int partitionCount, boolean allowTombstones) {
        EventConstraints.validatePartitionCount(partitionCount);
        if (record.key() == null || record.key().length > maxBytes) {
            throw new IllegalStateException("invalid completion marker or tombstone");
        }
        String id = EventCodec.utf8(record.key());
        int recordPartition = record.partition();
        if (id.isBlank() || recordPartition < 0 || recordPartition >= partitionCount) {
            throw new IllegalStateException("invalid completion identity/partition");
        }
        byte[] value = record.value();
        if (value == null) {
            if (!allowTombstones) {
                throw new IllegalStateException("invalid completion marker or tombstone");
            }
            return new Decoded(id, recordPartition, null);
        }
        if (value.length < 1) {
            throw new IllegalStateException("invalid completion marker or tombstone");
        }
        var buffer = ByteBuffer.wrap(value);
        byte version = buffer.get();
        if (version == 1) {
            if (value.length != V1_BYTES) {
                throw new IllegalStateException("invalid completion marker or tombstone");
            }
            int partition = buffer.getInt();
            byte[] hash = new byte[32];
            buffer.get(hash);
            if (partition != recordPartition) {
                throw new IllegalStateException("invalid completion identity/partition");
            }
            return new Decoded(id, partition, new CompletionMarker(id, partition, hash, NO_TIMESTAMP));
        }
        if (version == 2) {
            if (value.length != V2_BYTES) {
                throw new IllegalStateException("invalid completion marker or tombstone");
            }
            int partition = buffer.getInt();
            long completedAtMillis = buffer.getLong();
            byte[] hash = new byte[32];
            buffer.get(hash);
            if (partition != recordPartition || completedAtMillis < 0L) {
                throw new IllegalStateException("invalid completion identity/partition");
            }
            return new Decoded(id, partition, new CompletionMarker(id, partition, hash, completedAtMillis));
        }
        throw new IllegalStateException("unsupported completion format");
    }

    ProducerRecord<byte[], byte[]> record(String topic) {
        byte[] key = id.getBytes(StandardCharsets.UTF_8);
        if (completedAtMillis < 0L) {
            return new ProducerRecord<>(topic, partition, key,
                    ByteBuffer.allocate(V1_BYTES).put((byte) 1).putInt(partition).put(hash).array());
        }
        return new ProducerRecord<>(topic, partition, key,
                ByteBuffer.allocate(V2_BYTES).put((byte) 2).putInt(partition)
                        .putLong(completedAtMillis).put(hash).array());
    }

    ProducerRecord<byte[], byte[]> tombstoneRecord(String topic) {
        return new ProducerRecord<>(topic, partition, id.getBytes(StandardCharsets.UTF_8), null);
    }

    record Decoded(String id, int partition, CompletionMarker marker) {
        boolean isTombstone() { return marker == null; }
    }
}
