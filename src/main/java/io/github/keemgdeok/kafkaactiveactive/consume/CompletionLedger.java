package io.github.keemgdeok.kafkaactiveactive.consume;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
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

final class CompletionLedger implements AutoCloseable {
    static final int REPLAY_MAX_POLL_RECORDS = 2_000;
    private final ConsumerSettings settings;
    private final Map<String, Object> properties;
    private final Admin admin;
    private final KafkaConsumer<byte[], byte[]> reader;
    private final int partitionCount;
    private KafkaProducer<byte[], byte[]> writer;

    CompletionLedger(ConsumerSettings settings, Map<String, Object> properties) {
        this(settings, properties, () -> KafkaAccess.deadline(settings.operationTimeout()), 0);
    }

    CompletionLedger(ConsumerSettings settings, Map<String, Object> properties, long deadline) {
        this(settings, properties, () -> deadline, 0);
    }

    CompletionLedger(ConsumerSettings settings, Map<String, Object> properties, long deadline, int expectedPartitionCount) {
        this(settings, properties, () -> deadline, expectedPartitionCount);
    }

    private CompletionLedger(ConsumerSettings settings, Map<String, Object> properties, LongSupplier deadline,
                             int expectedPartitionCount) {
        if (expectedPartitionCount != 0) {
            EventConstraints.validatePartitionCount(expectedPartitionCount);
        }
        this.settings = settings;
        KafkaAccess.writer(properties, settings.operationTimeout(), settings.maxEventBytes());
        this.properties = Map.copyOf(properties);
        admin = Admin.create(adminProperties(settings, properties));
        KafkaConsumer<byte[], byte[]> opened = null;
        try {
            opened = new KafkaConsumer<>(ledgerReaderProperties(settings, properties));
            reader = opened;
            int discovered = discoverBusinessPartitionCount(deadline.getAsLong());
            if (expectedPartitionCount > 0 && discovered != expectedPartitionCount) {
                throw new IllegalStateException("business topic partition count mismatch: expected "
                        + expectedPartitionCount + " but found " + discovered);
            }
            partitionCount = discovered;
            ensureTopic(deadline);
        } catch (RuntimeException failure) {
            try { if (opened != null) { opened.close(CloseOptions.timeout(Duration.ZERO)); } }
            finally { admin.close(Duration.ZERO); }
            throw failure;
        }
    }

    int partitionCount() {
        return partitionCount;
    }

    private int discoverBusinessPartitionCount(long deadline) {
        var topicFuture = admin.describeTopics(List.of(settings.topic())).allTopicNames();
        var businessResource = settings.dedupWindow() == null
                ? null
                : new ConfigResource(ConfigResource.Type.TOPIC, settings.topic());
        var configFuture = businessResource == null ? null : admin.describeConfigs(List.of(businessResource)).all();
        var topic = await(topicFuture, deadline).get(settings.topic());
        int count = topic.partitions().size();
        if (!EventConstraints.isValidPartitionCount(count)
                || topic.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("business topic must have an even number (2.."
                    + EventConstraints.MAX_PARTITION_COUNT + ") of RF=1 partitions");
        }
        if (configFuture != null) {
            verifyBusinessRetentionForDedupWindow(await(configFuture, deadline).get(businessResource));
        }
        return count;
    }

    private void verifyBusinessRetentionForDedupWindow(org.apache.kafka.clients.admin.Config config) {
        if (settings.dedupWindow() == null) { return; }
        long retentionMs = KafkaAccess.verifyBusinessRetentionConfig(
                settings.topic(), config, settings.retentionMode());
        long requiredMinMs;
        try {
            requiredMinMs = Math.addExact(retentionMs, settings.clockSkewBuffer().toMillis());
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(
                    "business topic retention.ms + clockSkewBuffer overflows for dedupWindow validation", overflow);
        }
        if (settings.dedupWindow().toMillis() < requiredMinMs) {
            throw new IllegalArgumentException(
                    "dedupWindow (" + settings.dedupWindow().toMillis()
                            + "ms) must be >= business topic retention.ms (" + retentionMs
                            + "ms) + clockSkewBuffer (" + settings.clockSkewBuffer().toMillis() + "ms)");
        }
    }

    private void ensureTopic(LongSupplier deadline) {
        String createdId = null;
        try {
            var creation = admin.createTopics(List.of(new NewTopic(settings.completionTopic(),
                    partitionCount, (short) 1).configs(Map.of(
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
                if (topic.partitions().size() != partitionCount
                        || topic.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
                    throw new IllegalStateException("completion topic must have " + partitionCount + " RF=1 partitions");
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
        if (description.partitions().size() != partitionCount
                || description.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("completion topic must have " + partitionCount + " RF=1 partitions");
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
        var completionResource = new ConfigResource(ConfigResource.Type.TOPIC, settings.completionTopic());
        var businessResource = settings.dedupWindow() == null
                ? null
                : new ConfigResource(ConfigResource.Type.TOPIC, settings.topic());
        var topicsFuture = admin.describeTopics(List.of(settings.topic(), settings.completionTopic())).allTopicNames();
        var clusterFuture = admin.describeCluster().clusterId();
        var configFuture = !fullPolicyCheck ? null
                : admin.describeConfigs(businessResource == null
                        ? List.of(completionResource)
                        : List.of(completionResource, businessResource)).all();
        var descriptions = await(topicsFuture, deadline);
        var business = descriptions.get(settings.topic());
        if (business.partitions().size() != partitionCount
                || business.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("business topic must have " + partitionCount + " RF=1 partitions");
        }
        if (!expectedBusinessTopicId.equals(business.topicId().toString())) {
            throw new IllegalStateException("business topic identity changed; consumer recovery is required");
        }
        var completion = descriptions.get(settings.completionTopic());
        if (completion.partitions().size() != partitionCount
                || completion.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("completion topic must have " + partitionCount + " RF=1 partitions");
        }
        if (fullPolicyCheck) {
            var configs = await(configFuture, deadline);
            verifyCompletionConfig(configs.get(completionResource));
            if (businessResource != null) {
                verifyBusinessRetentionForDedupWindow(configs.get(businessResource));
            }
        }
        String clusterId = await(clusterFuture, deadline);
        var ends = reader.endOffsets(partitions(), remaining(deadline));
        verify(boundary, new Snapshot(clusterId, completion.topicId().toString(), Map.of(), ends));
    }

    void verifyPeer(Snapshot boundary, long deadline, boolean fullPolicyCheck) {
        var completionResource = new ConfigResource(ConfigResource.Type.TOPIC, settings.completionTopic());
        var businessResource = settings.dedupWindow() == null
                ? null
                : new ConfigResource(ConfigResource.Type.TOPIC, settings.topic());
        var topicFuture = admin.describeTopics(List.of(settings.completionTopic())).allTopicNames();
        var clusterFuture = admin.describeCluster().clusterId();
        var configFuture = !fullPolicyCheck ? null
                : admin.describeConfigs(businessResource == null
                        ? List.of(completionResource)
                        : List.of(completionResource, businessResource)).all();
        var completion = await(topicFuture, deadline).get(settings.completionTopic());
        if (completion.partitions().size() != partitionCount
                || completion.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("completion topic must have " + partitionCount + " RF=1 partitions");
        }
        if (fullPolicyCheck) {
            var configs = await(configFuture, deadline);
            verifyCompletionConfig(configs.get(completionResource));
            if (businessResource != null) {
                verifyBusinessRetentionForDedupWindow(configs.get(businessResource));
            }
        }
        String clusterId = await(clusterFuture, deadline);
        var ends = reader.endOffsets(partitions(), remaining(deadline));
        verify(boundary, new Snapshot(clusterId, completion.topicId().toString(), Map.of(), ends));
    }

    CompletedIndex replay(Snapshot boundary) {
        return replay(boundary, EventConstraints.partitionIds(partitionCount));
    }

    CompletedIndex replay(Snapshot boundary, java.util.Set<Integer> owned) {
        return replay(boundary, owned, KafkaAccess.deadline(settings.replayTimeout()));
    }

    CompletedIndex replay(Snapshot boundary, java.util.Set<Integer> owned, long deadline) {
        var index = new CompletedIndex(settings);
        replayEntries(boundary, owned, deadline, index::apply);
        return index;
    }

    void replayEntries(Snapshot boundary, java.util.Set<Integer> owned, long deadline,
                       Consumer<CompletionMarker.Decoded> visitor) {
        boolean allowTombstones = settings.dedupWindow() != null;
        var assigned = partitions().stream().filter(partition -> owned.contains(partition.partition())).toList();
        reader.assign(assigned);
        assigned.forEach(partition -> reader.seek(partition, boundary.beginning().get(partition)));
        while (hasRemaining(assigned, boundary, deadline)) {
            Duration wait = replayRemaining(deadline, System::nanoTime);
            if (wait.compareTo(Duration.ofMillis(100)) > 0) { wait = Duration.ofMillis(100); }
            for (var record : reader.poll(wait)) {
                if (record.offset() < boundary.end().get(new TopicPartition(record.topic(), record.partition()))) {
                    visitor.accept(CompletionMarker.decodeEntry(
                            record, settings.maxEventBytes(), partitionCount, allowTombstones));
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

    void appendTombstoneBatch(List<CompletionMarker> expired, long deadline) {
        remaining(deadline);
        var producer = writer();
        remaining(deadline);
        var pending = new java.util.ArrayList<Future<org.apache.kafka.clients.producer.RecordMetadata>>(expired.size());
        for (var marker : expired) {
            remaining(deadline);
            pending.add(producer.send(marker.tombstoneRecord(settings.completionTopic())));
        }
        for (var future : pending) {
            await(future, deadline);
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
        for (int partition = 0; partition < partitionCount; partition++) {
            var producer = transactionProducer(partition);
            producer.close(Duration.ZERO);
        }
    }

    String businessTopicId() {
        var topic = await(admin.describeTopics(List.of(settings.topic())).allTopicNames()).get(settings.topic());
        if (topic.partitions().size() != partitionCount
                || topic.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new IllegalStateException("business topic must have " + partitionCount + " RF=1 partitions");
        }
        return topic.topicId().toString();
    }

    Map<Integer, Long> safeResumeOffsets(Snapshot boundary, RepairReport.LogBoundary targetDataBoundary) {
        if (settings.dedupWindow() == null) {
            return computeResumeOffsets(partitionCount, false, "", targetDataBoundary, Map.of());
        }
        String expectedMetadata = "kaa-ledger=" + boundary.topicId() + ";input=" + targetDataBoundary.topicId();
        var existing = committedOffsets(expectedMetadata);
        if (!existing.isEmpty()) {
            var config = readerProperties(settings, properties);
            config.put("auto.offset.reset", "none");
            try (var reader = new KafkaConsumer<byte[], byte[]>(config)) {
                existing.keySet().removeAll(KafkaAccess.truncatedPartitions(
                        reader, settings.topic(), existing, settings::operationTimeout));
            }
        }
        return computeResumeOffsets(partitionCount, true, expectedMetadata, targetDataBoundary, existing);
    }

    private Map<Integer, OffsetAndMetadata> committedOffsets(String expectedMetadata) {
        Map<Integer, OffsetAndMetadata> existing = new java.util.HashMap<>();
        try {
            var groupOffsets = await(admin.listConsumerGroupOffsets(settings.groupId()).partitionsToOffsetAndMetadata());
            for (int partition = 0; partition < partitionCount; partition++) {
                var offset = groupOffsets.get(new TopicPartition(settings.topic(), partition));
                if (offset != null && expectedMetadata.equals(offset.metadata())) { existing.put(partition, offset); }
            }
        } catch (IllegalStateException failure) {
            if (!(rootCause(failure) instanceof org.apache.kafka.common.errors.GroupIdNotFoundException)) {
                throw failure;
            }
        }
        return existing;
    }

    static Map<Integer, Long> computeResumeOffsets(int partitionCount, boolean finiteWindow,
                                                   String expectedMetadata,
                                                   RepairReport.LogBoundary targetDataBoundary,
                                                   Map<Integer, OffsetAndMetadata> existingOffsets) {
        var result = new java.util.HashMap<Integer, Long>(partitionCount);
        if (!finiteWindow) {
            for (int partition = 0; partition < partitionCount; partition++) {
                result.put(partition, 0L);
            }
            return Map.copyOf(result);
        }
        if (targetDataBoundary.partitions().size() != partitionCount) {
            throw new IllegalStateException("target business log partition count mismatch");
        }
        for (int partition = 0; partition < partitionCount; partition++) {
            var partBoundary = targetDataBoundary.partitions().get(partition);
            if (partBoundary == null) {
                throw new IllegalStateException("missing target boundary for partition " + partition);
            }
            long beginning = partBoundary.beginning();
            long end = partBoundary.end();
            if (beginning < 0 || end < beginning) {
                throw new IllegalStateException("invalid target boundary on partition " + partition);
            }
            long resume = beginning;
            var committed = existingOffsets.get(partition);
            if (committed != null && expectedMetadata.equals(committed.metadata())) {
                if (committed.offset() < 0 || committed.offset() > end) {
                    throw new IllegalStateException(
                            "target committed offset out of retained range on partition " + partition);
                }
                resume = Math.max(beginning, committed.offset());
            }
            result.put(partition, resume);
        }
        return Map.copyOf(result);
    }

    void resetInputOffsets(Snapshot boundary) {
        var zeros = new java.util.HashMap<Integer, Long>(partitionCount);
        for (int partition = 0; partition < partitionCount; partition++) {
            zeros.put(partition, 0L);
        }
        positionInputOffsets(boundary, zeros);
    }

    void positionInputOffsets(Snapshot boundary, Map<Integer, Long> targetOffsets) {
        requireGroupStopped();
        verify(boundary);
        String metadata = "kaa-ledger=" + boundary.topicId() + ";input=" + businessTopicId();
        var existing = committedOffsets(metadata);
        var offsets = new java.util.HashMap<TopicPartition, OffsetAndMetadata>(partitionCount);
        for (int partition = 0; partition < partitionCount; partition++) {
            Long resume = targetOffsets.get(partition);
            if (resume == null || resume < 0) {
                throw new IllegalStateException("missing or negative target resume offset for partition " + partition);
            }
            var committed = existing.get(partition);
            // Keep a reused offset as stored: its leader epoch is what detects a later loss of the log tail.
            offsets.put(new TopicPartition(settings.topic(), partition),
                    committed != null && committed.offset() == resume ? committed : new OffsetAndMetadata(resume, metadata));
        }
        await(admin.alterConsumerGroupOffsets(settings.groupId(), offsets).all());
    }

    void verifyBusinessBoundary(RepairReport.LogBoundary expected) {
        if (!expected.topicId().equals(businessTopicId())
                || !expected.clusterId().equals(await(admin.describeCluster().clusterId()))
                || expected.partitions().size() != partitionCount) {
            throw new IllegalStateException("business log identity changed after preparation");
        }
        var topicPartitions = EventConstraints.topicPartitions(settings.topic(), partitionCount);
        var options = new ListOffsetsOptions(IsolationLevel.READ_COMMITTED);
        var earliestSpecs = new java.util.HashMap<TopicPartition, OffsetSpec>(partitionCount);
        var latestSpecs = new java.util.HashMap<TopicPartition, OffsetSpec>(partitionCount);
        for (var partition : topicPartitions) {
            earliestSpecs.put(partition, OffsetSpec.earliest());
            latestSpecs.put(partition, OffsetSpec.latest());
        }
        var beginnings = await(admin.listOffsets(earliestSpecs, options).all());
        var ends = await(admin.listOffsets(latestSpecs, options).all());
        for (var partition : topicPartitions) {
            var before = expected.partitions().get(partition.partition());
            var after = ends.get(partition);
            if (beginnings.get(partition).offset() != before.beginning() || after.offset() < before.end()
                    || after.leaderEpoch().isEmpty() || after.leaderEpoch().orElseThrow() != before.leaderEpoch()) {
                throw new IllegalStateException("business log boundary or epoch changed after preparation");
            }
        }
    }

    static Map<String, Object> ledgerReaderProperties(ConsumerSettings settings, Map<String, Object> nativeConfig) {
        return KafkaAccess.reader(nativeConfig, Duration.ofSeconds(1), settings.operationTimeout(),
                Math.max(settings.maxBatchRecords(), REPLAY_MAX_POLL_RECORDS), settings.maxEventBytes(), "earliest");
    }

    static Map<String, Object> readerProperties(ConsumerSettings settings, Map<String, Object> nativeConfig) {
        return KafkaAccess.reader(nativeConfig, Duration.ofSeconds(1), settings.operationTimeout(),
                settings.maxBatchRecords(), settings.maxEventBytes(), "earliest");
    }

    static Map<String, Object> adminProperties(ConsumerSettings settings, Map<String, Object> nativeConfig) {
        return KafkaAccess.adminProperties(nativeConfig, Duration.ofSeconds(1), settings.operationTimeout());
    }

    private static Map<String, Object> writerProperties(ConsumerSettings settings, Map<String, Object> nativeConfig) {
        return KafkaAccess.writer(nativeConfig, settings.operationTimeout(), settings.operationTimeout(),
                settings.maxEventBytes());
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
        return EventConstraints.topicPartitions(settings.completionTopic(), partitionCount);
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
