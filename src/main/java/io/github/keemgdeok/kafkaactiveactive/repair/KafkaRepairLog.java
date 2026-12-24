package io.github.keemgdeok.kafkaactiveactive.repair;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess;
import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;

final class KafkaRepairLog implements RepairLog {
    static final int SCAN_MAX_POLL_RECORDS = 2_000;
    private static final Duration RPC_TIMEOUT = Duration.ofSeconds(5);
    private final RepairConfig config;
    private final Deadline deadline;
    private final Admin admin;
    private final KafkaConsumer<byte[], byte[]> consumer;
    private final KafkaProducer<byte[], byte[]> producer;
    private int partitionCount;

    KafkaRepairLog(RepairConfig config, Map<String, Object> properties, Deadline deadline) {
        this.config = config;
        this.deadline = deadline;
        admin = Admin.create(KafkaAccess.adminProperties(properties, Duration.ofSeconds(1), RPC_TIMEOUT));
        KafkaConsumer<byte[], byte[]> reader = null;
        try {
            reader = new KafkaConsumer<>(KafkaAccess.reader(properties, Duration.ofSeconds(1), RPC_TIMEOUT,
                    SCAN_MAX_POLL_RECORDS, config.maxEventBytes(), "none"));
            consumer = reader;
            producer = new KafkaProducer<>(KafkaAccess.writer(properties, RPC_TIMEOUT,
                    Duration.ofMillis(Math.min(1_000L, config.runTimeout().toMillis())), config.maxEventBytes()));
        } catch (RuntimeException failure) {
            if (reader != null) {
                reader.close(CloseOptions.timeout(Duration.ZERO));
            }
            admin.close(Duration.ZERO);
            throw failure;
        }
    }

    @Override
    public RepairReport.LogBoundary capture() {
        deadline.remaining();
        var topic = await(admin.describeTopics(List.of(config.topic())).allTopicNames()).get(config.topic());
        int count = topic.partitions().size();
        if (topic.topicId().equals(Uuid.ZERO_UUID) || !EventConstraints.isValidPartitionCount(count)
                || topic.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
            throw new RepairException(RepairException.Reason.INVALID_TOPOLOGY,
                    "expected topic ID and an even number (2.."
                            + EventConstraints.MAX_PARTITION_COUNT + ") of RF=1 partitions");
        }
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, config.topic());
        var topicConfig = await(admin.describeConfigs(List.of(resource)).all()).get(resource);
        try {
            KafkaAccess.verifyBusinessRetentionConfig(config.topic(), topicConfig, config.retentionMode());
        } catch (IllegalArgumentException invalid) {
            throw new RepairException(RepairException.Reason.INVALID_TOPOLOGY, invalid.getMessage(), invalid);
        }
        String clusterId = await(admin.describeCluster().clusterId());
        var topicPartitions = EventConstraints.topicPartitions(config.topic(), count);
        var options = new ListOffsetsOptions(IsolationLevel.READ_COMMITTED);
        Map<TopicPartition, OffsetSpec> earliestSpecs = new HashMap<>(count);
        Map<TopicPartition, OffsetSpec> latestSpecs = new HashMap<>(count);
        for (TopicPartition partition : topicPartitions) {
            earliestSpecs.put(partition, OffsetSpec.earliest());
            latestSpecs.put(partition, OffsetSpec.latest());
        }
        var beginning = await(admin.listOffsets(earliestSpecs, options).all());
        var ends = await(admin.listOffsets(latestSpecs, options).all());
        Map<Integer, RepairReport.PartitionBoundary> bounds = new HashMap<>(count);
        for (TopicPartition partition : topicPartitions) {
            long beginOffset = beginning.get(partition).offset();
            var end = ends.get(partition);
            if ((config.retentionMode() == RetentionMode.INFINITE && beginOffset != 0)
                    || beginOffset < 0 || end.offset() < beginOffset || end.leaderEpoch().isEmpty()) {
                throw new RepairException(RepairException.Reason.LOG_CHANGED,
                        "retained log beginning or leader epoch is unavailable");
            }
            bounds.put(partition.partition(), new RepairReport.PartitionBoundary(beginOffset, end.offset(),
                    end.leaderEpoch().orElseThrow()));
        }
        partitionCount = count;
        return new RepairReport.LogBoundary(clusterId, topic.topicId().toString(), bounds);
    }

    @Override
    public Map<Integer, RepairWatermark> readWatermarks(RepairReport.LogBoundary local,
                                                        RepairReport.LogBoundary peer) {
        int count = local.partitions().size();
        ensureWatermarkTopic(count);
        var watermarkPartitions = EventConstraints.topicPartitions(config.watermarkTopic(), count);
        consumer.assign(watermarkPartitions);
        consumer.seekToBeginning(watermarkPartitions);
        var ends = consumer.endOffsets(watermarkPartitions, deadline.operationTimeout());
        var watermarks = new HashMap<Integer, RepairWatermark>(count);
        while (true) {
            deadline.remaining();
            boolean complete = true;
            for (TopicPartition partition : watermarkPartitions) {
                if (consumer.position(partition, deadline.operationTimeout()) < ends.get(partition)) {
                    complete = false;
                    break;
                }
            }
            if (complete) {
                return Map.copyOf(watermarks);
            }
            Duration wait = deadline.operationTimeout();
            if (wait.compareTo(Duration.ofMillis(200)) > 0) {
                wait = Duration.ofMillis(200);
            }
            for (var record : consumer.poll(wait)) {
                var tp = new TopicPartition(record.topic(), record.partition());
                if (record.offset() >= ends.get(tp)) { continue; }
                var decoded = RepairWatermark.decodeIfMatching(record, local, peer, count);
                if (decoded != null) {
                    watermarks.put(decoded.partition(), decoded);
                }
            }
        }
    }

    @Override
    public Set<Integer> truncated(Map<Integer, OffsetAndMetadata> verified) {
        return KafkaAccess.truncatedPartitions(consumer, config.topic(), verified, deadline::operationTimeout);
    }

    @Override
    public void writeWatermarks(List<RepairWatermark> watermarks) {
        if (watermarks.isEmpty()) { return; }
        deadline.remaining();
        var pending = new ArrayList<Future<RecordMetadata>>(watermarks.size());
        for (var watermark : watermarks) {
            deadline.remaining();
            pending.add(producer.send(watermark.record(config.watermarkTopic())));
        }
        for (var future : pending) {
            var ack = await(future);
            if (!ack.hasOffset()) {
                throw new RepairException(RepairException.Reason.CLIENT_FAILURE,
                        "repair watermark append returned no offset");
            }
        }
    }

    private void ensureWatermarkTopic(int count) {
        String topic = config.watermarkTopic();
        Uuid createdId = null;
        try {
            var creation = admin.createTopics(List.of(new NewTopic(topic, count, (short) 1).configs(Map.of(
                    "cleanup.policy", "compact", "retention.ms", "-1", "retention.bytes", "-1"))));
            await(creation.all());
            createdId = await(creation.topicId(topic));
        } catch (RepairException failure) {
            if (!isTopicExists(failure)) { throw failure; }
        }
        while (true) {
            deadline.remaining();
            try {
                var desc = await(admin.describeTopics(List.of(topic)).allTopicNames()).get(topic);
                if (desc.partitions().size() != count
                        || desc.partitions().stream().anyMatch(p -> p.replicas().size() != 1)) {
                    throw new RepairException(RepairException.Reason.INVALID_TOPOLOGY,
                            "repair watermark topic must have " + count + " RF=1 partitions");
                }
                if ((createdId == null || createdId.equals(desc.topicId()))
                        && desc.partitions().stream().allMatch(p -> p.leader() != null && p.leader().id() >= 0)) {
                    break;
                }
            } catch (RepairException waiting) {
                if (!isTransientTopicReadiness(waiting)) { throw waiting; }
            }
            java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
        }
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        var actual = await(admin.describeConfigs(List.of(resource)).all()).get(resource);
        if (!"compact".equals(actual.get("cleanup.policy").value())
                || !"-1".equals(actual.get("retention.ms").value())
                || !"-1".equals(actual.get("retention.bytes").value())) {
            throw new RepairException(RepairException.Reason.INVALID_TOPOLOGY,
                    "repair watermark topic requires cleanup.policy=compact and retention.ms/bytes=-1");
        }
    }

    private static boolean isTopicExists(Throwable failure) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current instanceof TopicExistsException) { return true; }
        }
        return false;
    }

    private static boolean isTransientTopicReadiness(Throwable failure) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException
                    || current instanceof org.apache.kafka.common.errors.LeaderNotAvailableException) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void scan(RepairReport.LogBoundary boundary, Map<Integer, Long> from,
                     Consumer<ConsumerRecord<byte[], byte[]>> visitor) {
        verify(boundary, config.retentionMode() == RetentionMode.FINITE_WINDOW ? from : null);
        var topicPartitions = EventConstraints.topicPartitions(config.topic(), boundary.partitions().size());
        consumer.assign(topicPartitions);
        for (TopicPartition partition : topicPartitions) {
            consumer.seek(partition, from.get(partition.partition()));
        }
        while (true) {
            deadline.remaining();
            boolean complete = true;
            for (TopicPartition partition : topicPartitions) {
                if (consumer.position(partition, deadline.operationTimeout())
                        < boundary.partitions().get(partition.partition()).end()) {
                    complete = false;
                    break;
                }
            }
            if (complete) {
                return;
            }
            Duration wait = deadline.operationTimeout();
            if (wait.compareTo(Duration.ofMillis(200)) > 0) {
                wait = Duration.ofMillis(200);
            }
            for (var record : consumer.poll(wait)) {
                var bounds = boundary.partitions().get(record.partition());
                if (record.offset() >= from.get(record.partition()) && record.offset() < bounds.end()) {
                    visitor.accept(record);
                }
            }
        }
    }

    @Override
    public void append(ConsumerRecord<byte[], byte[]> record) {
        appendBatch(List.of(record), ignored -> {});
    }

    @Override
    public void appendBatch(List<ConsumerRecord<byte[], byte[]>> records,
                            Consumer<ConsumerRecord<byte[], byte[]>> onAcked) {
        deadline.remaining();
        var pending = new ArrayList<Map.Entry<ConsumerRecord<byte[], byte[]>, Future<RecordMetadata>>>(records.size());
        int count = partitionCount > 0 ? partitionCount : EventConstraints.DEFAULT_PARTITION_COUNT;
        for (var record : records) {
            deadline.remaining();
            var copy = io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.replica(
                    config.topic(), record, config.maxEventBytes(), count);
            pending.add(Map.entry(record, producer.send(copy)));
        }
        for (var entry : pending) {
            var ack = await(entry.getValue());
            if (!ack.hasOffset()) {
                throw new RepairException(RepairException.Reason.CLIENT_FAILURE, "repair append returned no offset");
            }
            onAcked.accept(entry.getKey());
        }
    }

    private <T> T await(Future<T> future) {
        try {
            return future.get(deadline.operationTimeout().toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new RepairException(RepairException.Reason.CLOSED, "repair interrupted", failure);
        } catch (ExecutionException | TimeoutException failure) {
            deadline.remaining();
            throw new RepairException(RepairException.Reason.CLIENT_FAILURE, "Kafka repair request failed", failure);
        }
    }

    @Override
    public void close() {
        try {
            producer.close(Duration.ZERO);
        } finally {
            try {
                consumer.close(CloseOptions.timeout(Duration.ZERO));
            } finally {
                admin.close(Duration.ZERO);
            }
        }
    }
}
