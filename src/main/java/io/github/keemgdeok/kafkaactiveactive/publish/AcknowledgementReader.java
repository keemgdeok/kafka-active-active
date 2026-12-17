package io.github.keemgdeok.kafkaactiveactive.publish;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess;
import io.github.keemgdeok.kafkaactiveactive.replication.LogIdentity;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationConfig;

final class AcknowledgementReader {
    record Generation(LogIdentity source, LogIdentity target, int partitionCount) {
        Generation(LogIdentity source, LogIdentity target) {
            this(source, target, EventConstraints.DEFAULT_PARTITION_COUNT);
        }
    }
    private record ProbeResult(Generation generation, LogIdentity ackId) {}
    private static final long PROBE_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos();
    private final RoutedKafkaPublisher owner;
    private final int side;
    private final Map<String, Object> source;
    private final Map<String, Object> target;
    private final ReplicationConfig config;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Thread thread;
    private volatile KafkaConsumer<byte[], byte[]> consumer;
    private volatile String failure;
    private LogIdentity lastAckId;
    private final Map<TopicPartition, Long> lastOffsets = new HashMap<>();

    AcknowledgementReader(RoutedKafkaPublisher owner, int side, Map<String, Object> source,
                          Map<String, Object> target, ReplicationConfig config) {
        this.owner = owner; this.side = side; this.source = Map.copyOf(source);
        this.target = Map.copyOf(target); this.config = config;
        thread = Thread.ofPlatform().daemon().name("kaa-confirmation-" + side).unstarted(this::run);
    }
    void start() { thread.start(); }
    String failure() { return failure; }
    void stop() {
        closed.set(true);
        var reader = consumer;
        if (reader != null) { reader.wakeup(); }
        thread.interrupt();
    }
    void join(long end) throws InterruptedException {
        long remaining = end - System.nanoTime();
        if (thread.isAlive() && remaining > 0) { java.util.concurrent.TimeUnit.NANOSECONDS.timedJoin(thread, remaining); }
    }
    static Map<TopicPartition, Long> initialOffsets(LogIdentity currentAckId, LogIdentity previousAckId,
                                                    Map<TopicPartition, Long> resumedOffsets,
                                                    Map<TopicPartition, Long> beginnings,
                                                    Map<TopicPartition, Long> ends) {
        var starts = new HashMap<TopicPartition, Long>();
        if (previousAckId == null) {
            starts.putAll(ends);
        } else if (previousAckId.equals(currentAckId)) {
            for (var entry : ends.entrySet()) {
                var partition = entry.getKey();
                long end = entry.getValue();
                long beginning = beginnings.getOrDefault(partition, 0L);
                long target = resumedOffsets.getOrDefault(partition, end);
                starts.put(partition, Math.max(beginning, Math.min(target, end)));
            }
        } else {
            starts.putAll(beginnings);
        }
        return starts;
    }
    private void run() {
        while (!closed.get()) {
            try (var from = new KafkaAccess(source, config.operationTimeout());
                 var to = new KafkaAccess(target, config.operationTimeout())) {
                var reader = new KafkaConsumer<byte[], byte[]>(KafkaAccess.reader(source,
                        config.operationTimeout(), 100, config.maxEventBytes()));
                consumer = reader;
                var initial = probe(from, to, true, 0);
                var generation = initial.generation();
                var ackId = initial.ackId();
                var partitions = EventConstraints.topicPartitions(config.confirmationTopic(), generation.partitionCount());
                reader.assign(partitions);
                var beginnings = reader.beginningOffsets(partitions, config.operationTimeout());
                var ends = reader.endOffsets(partitions, config.operationTimeout());
                var starts = initialOffsets(ackId, lastAckId, lastOffsets, beginnings, ends);
                starts.forEach(reader::seek);
                lastAckId = ackId;
                lastOffsets.clear();
                lastOffsets.putAll(starts);
                owner.observe(side, generation);
                failure = null;
                long nextFullProbe = System.nanoTime() + PROBE_INTERVAL_NANOS;
                while (!closed.get()) {
                    var records = reader.poll(Duration.ofMillis(100));
                    boolean fullDue = System.nanoTime() >= nextFullProbe;
                    if (fullDue || owner.hasMatchingPending(records)) {
                        var current = probe(from, to, fullDue, generation.partitionCount());
                        if (!generation.equals(current.generation()) || !ackId.equals(current.ackId())) { break; }
                        if (fullDue) { nextFullProbe = System.nanoTime() + PROBE_INTERVAL_NANOS; }
                    }
                    for (var record : records) {
                        owner.receipt(side, record, generation);
                        lastOffsets.put(new TopicPartition(record.topic(), record.partition()), record.offset() + 1);
                    }
                }
            } catch (RuntimeException unavailable) {
                if (!closed.get()) { failure = unavailable.getClass().getSimpleName() + ": " + unavailable.getMessage(); }
            } finally {
                var reader = consumer; consumer = null; owner.observe(side, null);
                if (reader != null) {
                    boolean interrupted = Thread.interrupted();
                    try { reader.close(org.apache.kafka.clients.consumer.CloseOptions.timeout(Duration.ZERO)); }
                    finally { if (interrupted) { Thread.currentThread().interrupt(); } }
                }
            }
            if (!closed.get()) {
                try { Thread.sleep(250); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); return; }
            }
        }
    }
    private ProbeResult probe(KafkaAccess sourceAccess, KafkaAccess targetAccess,
                              boolean fullBusinessChecks, int expectedPartitionCount) {
        long end = KafkaAccess.deadline(config.operationTimeout());
        var pendingSource = sourceAccess.beginIdentities(
                List.of(config.topic(), config.confirmationTopic()),
                fullBusinessChecks ? config.topic() : null, expectedPartitionCount, config.retentionMode());
        var pendingTarget = targetAccess.beginIdentity(config.topic(), fullBusinessChecks,
                expectedPartitionCount, config.retentionMode());
        var sourceTopics = pendingSource.finishAllTopics(end);
        var targetTopic = pendingTarget.finishTopic(end);
        var sourceTopic = sourceTopics.get(config.topic());
        var ackTopic = sourceTopics.get(config.confirmationTopic());
        if (sourceTopic.partitionCount() != targetTopic.partitionCount()
                || sourceTopic.partitionCount() != ackTopic.partitionCount()) {
            throw new IllegalArgumentException("topic partition count mismatch across clusters or confirmation topic");
        }
        var sourceId = sourceTopic.identity();
        var targetId = targetTopic.identity();
        config.groupId(sourceId, targetId);
        return new ProbeResult(new Generation(sourceId, targetId, sourceTopic.partitionCount()), ackTopic.identity());
    }
}
