package io.github.keemgdeok.kafkaactiveactive.consume;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairReport;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

final class CompletionLedger implements AutoCloseable {
    static final int REPLAY_MAX_POLL_RECORDS = 2_000;
    private final ConsumerSettings settings;
    private final Map<String, Object> properties;
    private final Admin admin;
    private final KafkaConsumer<byte[], byte[]> reader;
    private KafkaProducer<byte[], byte[]> writer;

    CompletionLedger(ConsumerSettings settings, Map<String, Object> properties) {
        this(settings, properties, () -> KafkaAccess.deadline(settings.operationTimeout()));
    }

    CompletionLedger(ConsumerSettings settings, Map<String, Object> properties, long deadline) {
        this(settings, properties, () -> deadline);
    }

    private CompletionLedger(ConsumerSettings settings, Map<String, Object> properties, LongSupplier deadline) {
        this.settings = settings;
        this.properties = Map.copyOf(properties);
        if (!properties.containsKey("bootstrap.servers") || properties.containsKey("interceptor.classes")
                || properties.containsKey("transactional.id")) {
            throw new IllegalArgumentException("bootstrap required; interceptors/transactional.id are SDK-owned");
        }
        admin = Admin.create(adminProperties(settings, properties));
        KafkaConsumer<byte[], byte[]> opened = null;
        try {
            opened = new KafkaConsumer<>(ledgerReaderProperties(settings, properties));
            reader = opened;
            ensureTopic(deadline);
        } catch (RuntimeException failure) {
            try { if (opened != null) { opened.close(CloseOptions.timeout(Duration.ZERO)); } }
            finally { admin.close(Duration.ZERO); }
            throw failure;
        }
    }

    private void ensureTopic(LongSupplier deadline) {
        String createdId = null;
        try {
            var creation = admin.createTopics(List.of(new NewTopic(settings.completionTopic(),
                    EventConstraints.PARTITION_COUNT, (short) 1).configs(Map.of(
                    "cleanup.policy", "compact", "retention.ms", "-1", "retention.bytes", "-1"))));
            await(creation.all(), deadline.getAsLong());
            createdId = await(creation.topicId(settings.completionTopic()), deadline.getAsLong()).toString();
        } catch (IllegalStateException failure) {
            if (!(rootCause(failure) instanceof TopicExistsException)) { throw failure; }
        }
        awaitInitialMetadata(createdId, deadline.getAsLong());
        snapshot(deadline);
    }

    private void awaitInitialMetadata(String createdId, long deadline) {
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw new IllegalStateException("completion topic metadata readiness deadline elapsed", new TimeoutException());
            }
            try {
                var topic = admin.describeTopics(List.of(settings.completionTopic())).allTopicNames()
                        .get(remaining, TimeUnit.NANOSECONDS).get(settings.completionTopic());
                if (topic.partitions().size() != EventConstraints.PARTITION_COUNT
                        || topic.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
                    throw new IllegalStateException("completion topic must have two RF=1 partitions");
                }
                if ((createdId == null || createdId.equals(topic.topicId().toString()))
                        && topic.partitions().stream().allMatch(p -> p.leader() != null && p.leader().id() >= 0)) { return; }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("completion metadata readiness interrupted", failure);
            } catch (ExecutionException failure) {
                Throwable cause = rootCause(failure);
                if (!(cause instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException)
                        && !(cause instanceof org.apache.kafka.common.errors.LeaderNotAvailableException)) {
                    throw new IllegalStateException("completion metadata readiness failed", failure);
                }
            } catch (TimeoutException failure) {
                throw new IllegalStateException("completion metadata readiness deadline elapsed", failure);
            }
            java.util.concurrent.locks.LockSupport.parkNanos(Math.min(Duration.ofMillis(20).toNanos(), Math.max(0, deadline - System.nanoTime())));
        }
    }

    Snapshot snapshot() {
        return snapshot(() -> KafkaAccess.deadline(settings.operationTimeout()));
    }

    Snapshot snapshot(long deadline) {
        return snapshot(() -> deadline);
    }

    private Snapshot snapshot(LongSupplier deadline) {
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, settings.completionTopic());
        var topicFuture = admin.describeTopics(List.of(settings.completionTopic())).allTopicNames();
        var configFuture = admin.describeConfigs(List.of(resource)).all();
        var clusterFuture = admin.describeCluster().clusterId();
        var description = await(topicFuture, deadline.getAsLong()).get(settings.completionTopic());
        if (description.partitions().size() != EventConstraints.PARTITION_COUNT
                || description.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("completion topic must have two RF=1 partitions");
        }
        verifyCompletionConfig(await(configFuture, deadline.getAsLong()).get(resource));
        var partitions = partitions();
        return new Snapshot(await(clusterFuture, deadline.getAsLong()),
                description.topicId().toString(),
                reader.beginningOffsets(partitions, remaining(deadline.getAsLong())),
                reader.endOffsets(partitions, remaining(deadline.getAsLong())));
    }

    private static void verifyCompletionConfig(org.apache.kafka.clients.admin.Config config) {
        if (!"compact".equals(config.get("cleanup.policy").value())
                || !"-1".equals(config.get("retention.ms").value()) || !"-1".equals(config.get("retention.bytes").value())) {
            throw new IllegalStateException("completion topic must retain compacted history without deletion");
        }
    }

    void verifyActiveCommit(Snapshot boundary, String expectedBusinessTopicId, long deadline, boolean fullPolicyCheck) {
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, settings.completionTopic());
        var topicsFuture = admin.describeTopics(List.of(settings.topic(), settings.completionTopic())).allTopicNames();
        var clusterFuture = admin.describeCluster().clusterId();
        var configFuture = fullPolicyCheck ? admin.describeConfigs(List.of(resource)).all() : null;
        var descriptions = await(topicsFuture, deadline);
        var business = descriptions.get(settings.topic());
        if (business.partitions().size() != EventConstraints.PARTITION_COUNT
                || business.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("business topic must have two RF=1 partitions");
        }
        if (!expectedBusinessTopicId.equals(business.topicId().toString())) {
            throw new IllegalStateException("business topic identity changed; consumer recovery is required");
        }
        var completion = descriptions.get(settings.completionTopic());
        if (completion.partitions().size() != EventConstraints.PARTITION_COUNT
                || completion.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("completion topic must have two RF=1 partitions");
        }
        if (fullPolicyCheck) {
            verifyCompletionConfig(await(configFuture, deadline).get(resource));
        }
        String clusterId = await(clusterFuture, deadline);
        var ends = reader.endOffsets(partitions(), remaining(deadline));
        verify(boundary, new Snapshot(clusterId, completion.topicId().toString(), Map.of(), ends));
    }

    void verifyPeer(Snapshot boundary, long deadline, boolean fullPolicyCheck) {
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, settings.completionTopic());
        var topicFuture = admin.describeTopics(List.of(settings.completionTopic())).allTopicNames();
        var clusterFuture = admin.describeCluster().clusterId();
        var configFuture = fullPolicyCheck ? admin.describeConfigs(List.of(resource)).all() : null;
        var completion = await(topicFuture, deadline).get(settings.completionTopic());
        if (completion.partitions().size() != EventConstraints.PARTITION_COUNT
                || completion.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("completion topic must have two RF=1 partitions");
        }
        if (fullPolicyCheck) {
            verifyCompletionConfig(await(configFuture, deadline).get(resource));
        }
        String clusterId = await(clusterFuture, deadline);
        var ends = reader.endOffsets(partitions(), remaining(deadline));
        verify(boundary, new Snapshot(clusterId, completion.topicId().toString(), Map.of(), ends));
    }

    CompletedIndex replay(Snapshot boundary) {
        return replay(boundary, java.util.Set.of(0, 1));
    }

    CompletedIndex replay(Snapshot boundary, java.util.Set<Integer> owned) {
        return replay(boundary, owned, KafkaAccess.deadline(settings.replayTimeout()));
    }

    CompletedIndex replay(Snapshot boundary, java.util.Set<Integer> owned, long deadline) {
        var index = new CompletedIndex(settings);
        var assigned = partitions().stream().filter(partition -> owned.contains(partition.partition())).toList();
        reader.assign(assigned);
        assigned.forEach(partition -> reader.seek(partition, boundary.beginning().get(partition)));
        while (hasRemaining(assigned, boundary, deadline)) {
            Duration wait = replayRemaining(deadline, System::nanoTime);
            if (wait.compareTo(Duration.ofMillis(100)) > 0) { wait = Duration.ofMillis(100); }
            for (var record : reader.poll(wait)) {
                if (record.offset() < boundary.end().get(new TopicPartition(record.topic(), record.partition()))) {
                    index.add(CompletionMarker.decode(record, settings.maxEventBytes()));
                }
            }
        }
        long opDeadline = KafkaAccess.deadline(settings.operationTimeout());
        long verifyDeadline = (deadline - opDeadline < 0) ? deadline : opDeadline;
        var current = snapshot(verifyDeadline);
        verify(boundary, current);
        if (assigned.stream().anyMatch(partition -> !boundary.end().get(partition).equals(current.end().get(partition)))) {
            throw new IllegalStateException("completion history changed during replay; retry after writers are fenced/stopped");
        }
        return index;
    }

    private boolean hasRemaining(List<TopicPartition> assigned, Snapshot boundary, long deadline) {
        for (var partition : assigned) {
            Duration left = replayRemaining(deadline, System::nanoTime);
            Duration opTimeout = left.compareTo(settings.operationTimeout()) < 0 ? left : settings.operationTimeout();
            if (reader.position(partition, opTimeout) < boundary.end().get(partition)) {
                return true;
            }
        }
        return false;
    }

    static Duration replayRemaining(long deadline, LongSupplier clock) {
        long nanos = deadline - clock.getAsLong();
        if (nanos <= 0) {
            throw new IllegalStateException("completion replay deadline elapsed", new TimeoutException());
        }
        return Duration.ofNanos(nanos);
    }

    void verify(Snapshot boundary) {
        verify(boundary, snapshot());
    }

    static void verify(Snapshot boundary, Snapshot now) {
        if (!boundary.clusterId().equals(now.clusterId()) || !boundary.topicId().equals(now.topicId())
                || boundary.end().entrySet().stream().anyMatch(e -> now.end().get(e.getKey()) < e.getValue())) {
            throw new IllegalStateException("completion log identity or end changed");
        }
    }

    KafkaProducer<byte[], byte[]> transactionProducer(int partition) {
        var config = writerProperties(settings, properties);
        config.put("transactional.id", settings.transactionalId(partition));
        config.put("transaction.timeout.ms", 30_000);
        var producer = new KafkaProducer<byte[], byte[]>(config);
        try {
            producer.initTransactions();
            return producer;
        } catch (RuntimeException failure) {
            producer.close(Duration.ZERO);
            throw failure;
        }
    }

    void append(CompletionMarker marker) {
        await(writer().send(marker.record(settings.completionTopic())));
    }

    void append(CompletionMarker marker, long deadline) {
        remaining(deadline);
        var producer = writer();
        remaining(deadline);
        await(producer.send(marker.record(settings.completionTopic())), deadline);
    }

    void appendBatch(List<CompletionMarker> markers, long deadline, java.util.Set<String> confirmedIds) {
        remaining(deadline);
        var producer = writer();
        remaining(deadline);
        var pending = new java.util.ArrayList<Map.Entry<String, Future<org.apache.kafka.clients.producer.RecordMetadata>>>(markers.size());
        for (var marker : markers) {
            remaining(deadline);
            pending.add(Map.entry(marker.id(), producer.send(marker.record(settings.completionTopic()))));
        }
        for (var entry : pending) {
            await(entry.getValue(), deadline);
            confirmedIds.add(entry.getKey());
        }
    }

    private KafkaProducer<byte[], byte[]> writer() {
        if (writer == null) { writer = new KafkaProducer<>(writerProperties(settings, properties)); }
        return writer;
    }

    void requireGroupStopped() {
        try {
            var description = await(admin.describeConsumerGroups(List.of(settings.groupId())).all())
                    .get(settings.groupId());
            if (!description.members().isEmpty()) {
                throw new IllegalStateException("completion reconciliation requires the group stopped on both clusters");
            }
        } catch (IllegalStateException failure) {
            if (!(rootCause(failure) instanceof org.apache.kafka.common.errors.GroupIdNotFoundException)) { throw failure; }
        }
    }

    void fenceStoppedGroup() {
        requireGroupStopped();
        for (int partition = 0; partition < EventConstraints.PARTITION_COUNT; partition++) {
            var producer = transactionProducer(partition);
            producer.close(Duration.ZERO);
        }
    }

    String businessTopicId() {
        var topic = await(admin.describeTopics(List.of(settings.topic())).allTopicNames()).get(settings.topic());
        if (topic.partitions().size() != EventConstraints.PARTITION_COUNT
                || topic.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("business topic must have two RF=1 partitions");
        }
        return topic.topicId().toString();
    }

    void resetInputOffsets(Snapshot boundary) {
        requireGroupStopped();
        verify(boundary);
        String metadata = "kaa-ledger=" + boundary.topicId() + ";input=" + businessTopicId();
        await(admin.alterConsumerGroupOffsets(settings.groupId(), Map.of(
                new TopicPartition(settings.topic(), 0), new OffsetAndMetadata(0, metadata),
                new TopicPartition(settings.topic(), 1), new OffsetAndMetadata(0, metadata))).all());
    }

    void verifyBusinessBoundary(RepairReport.LogBoundary expected) {
        if (!expected.topicId().equals(businessTopicId())
                || !expected.clusterId().equals(await(admin.describeCluster().clusterId()))) {
            throw new IllegalStateException("business log identity changed after preparation");
        }
        var p0 = new TopicPartition(settings.topic(), 0);
        var p1 = new TopicPartition(settings.topic(), 1);
        var options = new ListOffsetsOptions(IsolationLevel.READ_COMMITTED);
        var beginnings = await(admin.listOffsets(Map.of(p0, OffsetSpec.earliest(),
                p1, OffsetSpec.earliest()), options).all());
        var ends = await(admin.listOffsets(Map.of(p0, OffsetSpec.latest(),
                p1, OffsetSpec.latest()), options).all());
        for (var partition : List.of(p0, p1)) {
            var before = expected.partitions().get(partition.partition());
            var after = ends.get(partition);
            if (beginnings.get(partition).offset() != before.beginning() || after.offset() < before.end()
                    || after.leaderEpoch().isEmpty() || after.leaderEpoch().orElseThrow() != before.leaderEpoch()) {
                throw new IllegalStateException("business log boundary or epoch changed after preparation");
            }
        }
    }

    static Map<String, Object> ledgerReaderProperties(ConsumerSettings settings, Map<String, Object> nativeConfig) {
        var config = readerProperties(settings, nativeConfig);
        config.put("max.poll.records", Math.max(settings.maxBatchRecords(), REPLAY_MAX_POLL_RECORDS));
        return config;
    }

    static Map<String, Object> readerProperties(ConsumerSettings settings, Map<String, Object> nativeConfig) {
        var config = adminProperties(settings, nativeConfig);
        config.put("key.deserializer", ByteArrayDeserializer.class.getName());
        config.put("value.deserializer", ByteArrayDeserializer.class.getName());
        config.put("enable.auto.commit", false);
        config.put("auto.offset.reset", "earliest");
        config.put("isolation.level", "read_committed");
        config.put("allow.auto.create.topics", false);
        config.put("max.poll.records", settings.maxBatchRecords());
        config.put("fetch.max.bytes", KafkaAccess.FETCH_MAX_BYTES);
        config.put("max.partition.fetch.bytes", settings.maxEventBytes() + EventConstraints.RECORD_OVERHEAD_BYTES);
        return config;
    }

    static Map<String, Object> adminProperties(ConsumerSettings settings, Map<String, Object> nativeConfig) {
        var config = new HashMap<String, Object>(nativeConfig);
        config.put("request.timeout.ms", 1_000);
        config.put("default.api.timeout.ms", (int) settings.operationTimeout().toMillis());
        return config;
    }

    private static Map<String, Object> writerProperties(ConsumerSettings settings, Map<String, Object> nativeConfig) {
        var config = adminProperties(settings, nativeConfig);
        config.put("key.serializer", ByteArraySerializer.class.getName());
        config.put("value.serializer", ByteArraySerializer.class.getName());
        config.put("acks", "all");
        config.put("enable.idempotence", true);
        config.put("max.in.flight.requests.per.connection", 5);
        config.put("retries", Integer.MAX_VALUE);
        config.put("max.block.ms", settings.operationTimeout().toMillis());
        config.put("linger.ms", 0);
        config.put("delivery.timeout.ms", (int) settings.operationTimeout().toMillis());
        config.put("buffer.memory", KafkaAccess.PRODUCER_BUFFER_BYTES);
        config.put("max.request.size", settings.maxEventBytes() + EventConstraints.RECORD_OVERHEAD_BYTES);
        return config;
    }

    private <T> T await(Future<T> future) {
        return await(future, KafkaAccess.deadline(settings.operationTimeout()));
    }

    private static <T> T await(Future<T> future, long deadline) {
        try { return future.get(remaining(deadline).toNanos(), TimeUnit.NANOSECONDS); }
        catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("completion operation interrupted", failure);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IllegalStateException("completion operation failed", failure);
        }
    }

    private static Duration remaining(long deadline) {
        long nanos = deadline - System.nanoTime();
        if (nanos <= 0) {
            throw new IllegalStateException("completion operation deadline elapsed", new TimeoutException());
        }
        return Duration.ofNanos(nanos);
    }

    private List<TopicPartition> partitions() {
        return List.of(new TopicPartition(settings.completionTopic(), 0), new TopicPartition(settings.completionTopic(), 1));
    }
    private static Throwable rootCause(Throwable failure) {
        while (failure.getCause() != null) { failure = failure.getCause(); }
        return failure;
    }

    @Override public void close() {
        try { if (writer != null) { writer.close(Duration.ZERO); } }
        finally {
            try { reader.close(CloseOptions.timeout(Duration.ZERO)); }
            finally { admin.close(Duration.ZERO); }
        }
    }
    record Snapshot(String clusterId, String topicId, Map<TopicPartition, Long> beginning, Map<TopicPartition, Long> end) {}
}
