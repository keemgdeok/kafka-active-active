package io.github.keemgdeok.kafkaactiveactive.internal;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.LogTruncationException;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import io.github.keemgdeok.kafkaactiveactive.replication.LogIdentity;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationConfig;
import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;

public final class KafkaAccess implements AutoCloseable {
    public static final int FETCH_MAX_BYTES = 16 * 1024 * 1024;
    public static final long PRODUCER_BUFFER_BYTES = 32L * 1024 * 1024;

    private final Admin admin;
    public KafkaAccess(Map<String, Object> properties, Duration timeout) {
        admin = Admin.create(adminProperties(properties, timeout, timeout));
    }

    public static void requireBootstrap(Map<String, Object> properties) {
        Objects.requireNonNull(properties, "properties");
        Object value = properties.get("bootstrap.servers");
        if (!(value instanceof String bootstrap) || bootstrap.isBlank()) {
            throw new IllegalArgumentException("bootstrap.servers must not be blank");
        }
    }

    public static void requireIndependentBootstraps(Map<String, Object> first, Map<String, Object> second) {
        requireBootstrap(first);
        requireBootstrap(second);
        if (Objects.equals(first.get("bootstrap.servers"), second.get("bootstrap.servers"))) {
            throw new IllegalArgumentException("independent bootstrap configurations required");
        }
    }

    public static Map<String, Object> adminProperties(Map<String, Object> supplied,
                                                      Duration requestTimeout, Duration apiTimeout) {
        requireBootstrap(supplied);
        var values = new HashMap<>(supplied);
        values.put("request.timeout.ms", (int) requestTimeout.toMillis());
        values.put("default.api.timeout.ms", (int) apiTimeout.toMillis());
        return values;
    }

    /**
     * Returns the partitions whose log lost events below the given positions, even if new events reused those offsets.
     * The consumer must use {@code auto.offset.reset=none}; its assignment is replaced.
     */
    public static Set<Integer> truncatedPartitions(KafkaConsumer<byte[], byte[]> consumer, String topic,
                                                   Map<Integer, OffsetAndMetadata> positions,
                                                   Supplier<Duration> timeout) {
        var truncated = new HashSet<Integer>();
        positions.forEach((partition, position) -> {
            if (position.offset() == 0 || position.leaderEpoch().isEmpty()) { return; }
            var topicPartition = new TopicPartition(topic, partition);
            consumer.assign(List.of(topicPartition));
            // Resolving a position first loads the leader epoch. Without it the client skips validation of the seek.
            consumer.seekToBeginning(List.of(topicPartition));
            consumer.position(topicPartition, timeout.get());
            consumer.seek(topicPartition, position);
            try { consumer.position(topicPartition, timeout.get()); }
            catch (LogTruncationException lost) { truncated.add(partition); }
        });
        return truncated;
    }

    public record TopicIdentity(LogIdentity identity, int partitionCount) {}

    public LogIdentity identity(String topic, long deadline, boolean business) {
        return beginIdentity(topic, business).finish(deadline);
    }

    public PendingIdentity beginIdentity(String topic, boolean fullBusinessChecks) {
        return beginIdentities(List.of(topic), fullBusinessChecks ? topic : null, 0, RetentionMode.INFINITE);
    }

    public PendingIdentity beginIdentity(String topic, boolean fullBusinessChecks, int expectedPartitionCount) {
        return beginIdentities(List.of(topic), fullBusinessChecks ? topic : null,
                expectedPartitionCount, RetentionMode.INFINITE);
    }

    public PendingIdentity beginIdentity(String topic, boolean fullBusinessChecks, int expectedPartitionCount,
                                         RetentionMode retentionMode) {
        return beginIdentities(List.of(topic), fullBusinessChecks ? topic : null,
                expectedPartitionCount, retentionMode);
    }

    public PendingIdentity beginIdentities(Collection<String> topics, String fullBusinessTopic) {
        return beginIdentities(topics, fullBusinessTopic, 0, RetentionMode.INFINITE);
    }

    public PendingIdentity beginIdentities(Collection<String> topics, String fullBusinessTopic,
                                           int expectedPartitionCount) {
        return beginIdentities(topics, fullBusinessTopic, expectedPartitionCount, RetentionMode.INFINITE);
    }

    public PendingIdentity beginIdentities(Collection<String> topics, String fullBusinessTopic,
                                           int expectedPartitionCount, RetentionMode retentionMode) {
        Objects.requireNonNull(retentionMode, "retentionMode");
        if (expectedPartitionCount != 0) {
            EventConstraints.validatePartitionCount(expectedPartitionCount);
        }
        var topicsFuture = admin.describeTopics(topics).allTopicNames();
        var clusterFuture = admin.describeCluster().clusterId();
        KafkaFuture<Map<ConfigResource, Config>> configsFuture = null;
        KafkaFuture<Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo>> offsetsFuture = null;
        if (fullBusinessTopic != null) {
            var resource = new ConfigResource(ConfigResource.Type.TOPIC, fullBusinessTopic);
            configsFuture = admin.describeConfigs(List.of(resource)).all();
            if (expectedPartitionCount > 0 && retentionMode == RetentionMode.INFINITE) {
                offsetsFuture = admin.listOffsets(earliestSpecs(fullBusinessTopic, expectedPartitionCount)).all();
            }
        }
        return new PendingIdentity(fullBusinessTopic, expectedPartitionCount, retentionMode,
                topicsFuture, clusterFuture, configsFuture, offsetsFuture);
    }

    private static Map<TopicPartition, OffsetSpec> earliestSpecs(String topic, int partitionCount) {
        var specs = new HashMap<TopicPartition, OffsetSpec>(partitionCount);
        for (int partition = 0; partition < partitionCount; partition++) {
            specs.put(new TopicPartition(topic, partition), OffsetSpec.earliest());
        }
        return specs;
    }

    public final class PendingIdentity {
        private final String fullBusinessTopic;
        private final int expectedPartitionCount;
        private final RetentionMode retentionMode;
        private final KafkaFuture<Map<String, TopicDescription>> topicsFuture;
        private final KafkaFuture<String> clusterFuture;
        private final KafkaFuture<Map<ConfigResource, Config>> configsFuture;
        private final KafkaFuture<Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo>> offsetsFuture;

        private PendingIdentity(String fullBusinessTopic,
                                int expectedPartitionCount,
                                RetentionMode retentionMode,
                                KafkaFuture<Map<String, TopicDescription>> topicsFuture,
                                KafkaFuture<String> clusterFuture,
                                KafkaFuture<Map<ConfigResource, Config>> configsFuture,
                                KafkaFuture<Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo>> offsetsFuture) {
            this.fullBusinessTopic = fullBusinessTopic;
            this.expectedPartitionCount = expectedPartitionCount;
            this.retentionMode = retentionMode;
            this.topicsFuture = topicsFuture;
            this.clusterFuture = clusterFuture;
            this.configsFuture = configsFuture;
            this.offsetsFuture = offsetsFuture;
        }

        public LogIdentity finish(long deadline) {
            return finishTopic(deadline).identity();
        }

        public TopicIdentity finishTopic(long deadline) {
            var all = finishAllTopics(deadline);
            if (all.size() != 1) {
                throw new IllegalStateException("expected single topic identity");
            }
            return all.values().iterator().next();
        }

        public Map<String, LogIdentity> finishAll(long deadline) {
            var topics = finishAllTopics(deadline);
            var result = new HashMap<String, LogIdentity>(topics.size());
            topics.forEach((name, value) -> result.put(name, value.identity()));
            return result;
        }

        public Map<String, TopicIdentity> finishAllTopics(long deadline) {
            var descriptions = await(topicsFuture, deadline);
            String clusterId = await(clusterFuture, deadline);
            var result = new HashMap<String, TopicIdentity>();
            for (var entry : descriptions.entrySet()) {
                var topicIdentity = validateDescription(clusterId, entry.getValue());
                if (expectedPartitionCount > 0 && topicIdentity.partitionCount() != expectedPartitionCount) {
                    throw new IllegalArgumentException(
                            "unexpected partition count for " + entry.getKey() + ": expected "
                                    + expectedPartitionCount + " but found " + topicIdentity.partitionCount());
                }
                result.put(entry.getKey(), topicIdentity);
            }
            if (fullBusinessTopic != null) {
                var resource = new ConfigResource(ConfigResource.Type.TOPIC, fullBusinessTopic);
                Config actualConfig = await(configsFuture, deadline).get(resource);
                verifyBusinessRetentionConfig(fullBusinessTopic, actualConfig, retentionMode);
                if (retentionMode == RetentionMode.INFINITE) {
                    var businessOffsetsFuture = offsetsFuture != null
                            ? offsetsFuture
                            : admin.listOffsets(earliestSpecs(fullBusinessTopic,
                                    result.get(fullBusinessTopic).partitionCount())).all();
                    var beginnings = await(businessOffsetsFuture, deadline);
                    if (beginnings.values().stream().anyMatch(offset -> offset.offset() != 0)) {
                        throw new IllegalStateException("business log beginning changed; full retained history required");
                    }
                }
            }
            return result;
        }

        public LogIdentity finish(String topic, long deadline) {
            return finishAll(deadline).get(topic);
        }
    }

    private static TopicIdentity validateDescription(String clusterId, TopicDescription value) {
        if (value.topicId().equals(Uuid.ZERO_UUID) || value.partitions().stream()
                .anyMatch(p -> p.leader() == null || p.leader().id() < 0)) {
            throw new org.apache.kafka.common.errors.TimeoutException("topic identity/leader not ready");
        }
        int partitionCount = value.partitions().size();
        if (!EventConstraints.isValidPartitionCount(partitionCount)
                || value.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalArgumentException(
                    "expected native topic ID and an even number (2.."
                            + EventConstraints.MAX_PARTITION_COUNT + ") of RF=1 partitions");
        }
        return new TopicIdentity(new LogIdentity(clusterId, value.topicId().toString()), partitionCount);
    }

    public void confirmationTopic(ReplicationConfig config, long deadline) {
        confirmationTopic(config, EventConstraints.DEFAULT_PARTITION_COUNT, deadline);
    }

    public void confirmationTopic(ReplicationConfig config, int partitionCount, long deadline) {
        EventConstraints.validatePartitionCount(partitionCount);
        var values = Map.of("cleanup.policy", "delete", "retention.ms", "3600000", "retention.bytes", "-1");
        try {
            await(admin.createTopics(List.of(new NewTopic(config.confirmationTopic(), partitionCount, (short) 1)
                    .configs(values))).all(), deadline);
        } catch (TopicExistsException exists) { }
        beginIdentity(config.confirmationTopic(), false, partitionCount).finishTopic(deadline);
        requireConfig(config.confirmationTopic(), values, deadline);
    }

    private void requireConfig(String topic, Map<String, String> expected, long deadline) {
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        verifyConfig(topic, await(admin.describeConfigs(List.of(resource)).all(), deadline).get(resource), expected);
    }

    public static long verifyBusinessRetentionConfig(String topic, Config actual, RetentionMode retentionMode) {
        verifyConfig(topic, actual, Map.of("cleanup.policy", "delete", "retention.bytes", "-1"));
        String retentionMsRaw = actual.get("retention.ms").value();
        if (retentionMode == RetentionMode.INFINITE) {
            if (!"-1".equals(retentionMsRaw)) {
                throw new IllegalArgumentException(topic + " requires retention.ms=-1");
            }
            return -1L;
        }
        long retentionMs;
        try {
            retentionMs = Long.parseLong(retentionMsRaw);
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException(topic + " requires positive retention.ms for FINITE_WINDOW mode", invalid);
        }
        if (retentionMs <= 0) {
            throw new IllegalArgumentException(topic + " requires positive retention.ms for FINITE_WINDOW mode: " + retentionMsRaw);
        }
        return retentionMs;
    }

    private static void verifyConfig(String topic, Config actual, Map<String, String> expected) {
        expected.forEach((key, value) -> {
            if (!value.equals(actual.get(key).value())) {
                throw new IllegalArgumentException(topic + " requires " + key + "=" + value);
            }
        });
    }
    public static long deadline(Duration duration) { return System.nanoTime() + duration.toNanos(); }
    public static <T> T await(Future<T> future, long deadline) {
        try {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) { throw new org.apache.kafka.common.errors.TimeoutException("operation deadline elapsed"); }
            return future.get(remaining, TimeUnit.NANOSECONDS);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof RuntimeException runtime) { throw runtime; }
            throw new KafkaException("native operation failed", failed.getCause());
        } catch (java.util.concurrent.TimeoutException timedOut) {
            throw new org.apache.kafka.common.errors.TimeoutException("operation deadline elapsed", timedOut);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new KafkaException("native operation interrupted", interrupted);
        }
    }
    public static Map<String, Object> reader(Map<String, Object> supplied, Duration timeout,
                                             int batch, int maxEventBytes) {
        var config = reader(supplied, timeout, timeout, batch, maxEventBytes, "none");
        config.putIfAbsent("session.timeout.ms", 6_000);
        config.putIfAbsent("heartbeat.interval.ms", 500);
        config.putIfAbsent("max.poll.interval.ms", 120_000);
        return config;
    }

    public static Map<String, Object> reader(Map<String, Object> supplied, Duration requestTimeout,
                                             Duration apiTimeout, int batch, int maxEventBytes,
                                             String autoOffsetReset) {
        var config = adminProperties(supplied, requestTimeout, apiTimeout);
        if (config.containsKey("interceptor.classes")) { throw new IllegalArgumentException("interceptors unsupported"); }
        config.put("key.deserializer", ByteArrayDeserializer.class.getName());
        config.put("value.deserializer", ByteArrayDeserializer.class.getName());
        config.put("enable.auto.commit", false);
        config.put("auto.offset.reset", autoOffsetReset);
        config.put("isolation.level", "read_committed");
        config.put("allow.auto.create.topics", false);
        config.put("max.poll.records", batch);
        config.put("fetch.max.bytes", FETCH_MAX_BYTES);
        config.put("max.partition.fetch.bytes", maxEventBytes + EventConstraints.RECORD_OVERHEAD_BYTES);
        return config;
    }

    public static Map<String, Object> writer(Map<String, Object> supplied, Duration timeout, int maxEventBytes) {
        return writer(supplied, timeout, timeout, maxEventBytes);
    }

    public static Map<String, Object> writer(Map<String, Object> supplied, Duration deliveryTimeout,
                                             Duration maxBlockTimeout, int maxEventBytes) {
        requireBootstrap(supplied);
        var config = new HashMap<>(supplied);
        if (config.containsKey("interceptor.classes") || config.containsKey("transactional.id")
                || config.containsKey("partitioner.class")) {
            throw new IllegalArgumentException("external transactions, interceptors and partitioners unsupported");
        }
        config.put("key.serializer", ByteArraySerializer.class.getName());
        config.put("value.serializer", ByteArraySerializer.class.getName());
        config.put("acks", "all");
        config.put("enable.idempotence", true);
        config.put("max.in.flight.requests.per.connection", 5);
        config.put("retries", Integer.MAX_VALUE);
        config.put("linger.ms", 0);
        config.put("request.timeout.ms", 1_000);
        config.put("delivery.timeout.ms", (int) Math.max(1_000L, deliveryTimeout.toMillis()));
        config.put("max.block.ms", maxBlockTimeout.toMillis());
        config.put("buffer.memory", PRODUCER_BUFFER_BYTES);
        config.put("max.request.size", maxEventBytes + EventConstraints.RECORD_OVERHEAD_BYTES);
        return config;
    }
    @Override public void close() { admin.close(Duration.ZERO); }
}
