package io.github.keemgdeok.kafkaactiveactive.internal;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Utils;

public final class EventConstraints {
    public static final int DEFAULT_PARTITION_COUNT = 2;
    public static final int PARTITION_COUNT = DEFAULT_PARTITION_COUNT;
    public static final int MAX_PARTITION_COUNT = 256;
    public static final int DEFAULT_MAX_EVENT_BYTES = 900_000;
    public static final int RECORD_OVERHEAD_BYTES = 1_024;
    public static final int MAX_EVENT_BYTES = 16 * 1024 * 1024;

    private EventConstraints() {}

    public static void validate(String topic, int maxEventBytes) {
        if (topic == null || !topic.matches("[a-zA-Z0-9._-]{1,249}")
                || topic.equals(".") || topic.equals("..")) {
            throw new IllegalArgumentException("invalid Kafka topic name");
        }
        if (maxEventBytes < 1 || maxEventBytes > MAX_EVENT_BYTES) {
            throw new IllegalArgumentException("maxEventBytes must be 1..16MiB");
        }
    }

    public static boolean isValidPartitionCount(int partitionCount) {
        return partitionCount >= DEFAULT_PARTITION_COUNT
                && partitionCount <= MAX_PARTITION_COUNT
                && (partitionCount & 1) == 0;
    }

    public static void validatePartitionCount(int partitionCount) {
        if (!isValidPartitionCount(partitionCount)) {
            throw new IllegalArgumentException(
                    "partitionCount must be an even integer between "
                            + DEFAULT_PARTITION_COUNT + " and " + MAX_PARTITION_COUNT + ": " + partitionCount);
        }
    }

    public static int partition(byte[] key) {
        return partition(key, DEFAULT_PARTITION_COUNT);
    }

    public static int partition(byte[] key, int partitionCount) {
        validatePartitionCount(partitionCount);
        return Utils.toPositive(Utils.murmur2(key)) % partitionCount;
    }

    public static int preferredSide(int partition) {
        if (partition < 0 || partition >= MAX_PARTITION_COUNT) {
            throw new IllegalArgumentException("invalid partition: " + partition);
        }
        return partition & 1;
    }

    public static List<TopicPartition> topicPartitions(String topic, int partitionCount) {
        validatePartitionCount(partitionCount);
        return IntStream.range(0, partitionCount)
                .mapToObj(partition -> new TopicPartition(topic, partition))
                .toList();
    }

    public static Set<Integer> partitionIds(int partitionCount) {
        validatePartitionCount(partitionCount);
        return IntStream.range(0, partitionCount)
                .boxed()
                .collect(Collectors.toUnmodifiableSet());
    }
}
