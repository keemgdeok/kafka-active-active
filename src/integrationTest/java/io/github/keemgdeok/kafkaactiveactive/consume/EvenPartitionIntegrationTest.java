package io.github.keemgdeok.kafkaactiveactive.consume;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishConfig;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishResult;
import io.github.keemgdeok.kafkaactiveactive.publish.RoutedKafkaPublisher;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairConfig;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairException;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairService;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationConfig;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationService;
import io.github.keemgdeok.kafkaactiveactive.support.KafkaPair;
import io.github.keemgdeok.kafkaactiveactive.support.ManagedConsumer;
import io.github.keemgdeok.kafkaactiveactive.support.NativeLog;
import io.github.keemgdeok.kafkaactiveactive.support.ReplicationFixture;
import io.github.keemgdeok.kafkaactiveactive.verification.EventAudit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.GroupState;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

@SuppressWarnings("try")
class EvenPartitionIntegrationTest {
    private static final KafkaPair KAFKA = new KafkaPair("even-partition-brokers");

    @BeforeAll static void start() { KAFKA.start(); }
    @AfterAll static void stop() throws Exception { KAFKA.close(); }

    @Test
    void fourPartitionTopicSupportsPublishReplicationFourInstanceRebalancePartialCommitAndGroupTransition() throws Exception {
        String topic = "four-part-" + UUID.randomUUID();
        KAFKA.createTopic(topic, 4);
        var settings = new ConsumerSettings(topic, "four-part-group-" + UUID.randomUUID(),
                Duration.ofSeconds(5), 100, 10_000, 8L * 1024 * 1024, 4_096);

        // 1) Publish 24 events across all 4 partitions (6 per partition) and verify parity routing + replication.
        List<Event> initial = eventsAcrossPartitions("init", 4, 6);
        try (var replication = ReplicationFixture.start(topic, KAFKA.aProperties(), KAFKA.bProperties());
             var publisher = ReplicationFixture.ready(RoutedKafkaPublisher.open(
                     PublishConfig.defaults(topic), KAFKA.aProperties(), KAFKA.bProperties()))) {
            for (var event : initial) {
                var result = publisher.send(event).toCompletableFuture().get(10, TimeUnit.SECONDS);
                assertEquals(PublishResult.Status.CONFIRMED, result.status(), result::toString);
                assertEquals(event.partition(4), result.partition());
            }
        }
        var rawA = NativeLog.read(KAFKA.aProperties(), topic);
        var rawB = NativeLog.read(KAFKA.bProperties(), topic);
        assertEquals(initial.size(), rawA.size());
        assertEquals(initial.size(), rawB.size());
        for (var record : rawA) {
            assertEquals(record.partition() % 2 == 0 ? EventCodec.Kind.RAW : EventCodec.Kind.REPLICA,
                    EventCodec.kind(record));
        }
        for (var record : rawB) {
            assertEquals(record.partition() % 2 == 1 ? EventCodec.Kind.RAW : EventCodec.Kind.REPLICA,
                    EventCodec.kind(record));
        }
        EventAudit.read(KAFKA.aProperties(), List.of(topic), initial).requireComplete();
        EventAudit.read(KAFKA.bProperties(), List.of(topic), initial).requireComplete();

        // 2) Four concurrent consumers in one group each own 1 of the 4 partitions and commit all 24 events once.
        var calls = new ConcurrentHashMap<String, AtomicInteger>();
        try (var c1 = new ManagedConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties(), calls, false);
             var c2 = new ManagedConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties(), calls, false);
             var c3 = new ManagedConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties(), calls, false);
             var c4 = new ManagedConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties(), calls, false)) {
            await(() -> stableMembers(KAFKA.aProperties(), settings.groupId(), 4)
                    && c1.assignment().size() == 1 && c2.assignment().size() == 1
                    && c3.assignment().size() == 1 && c4.assignment().size() == 1);
            Set<Integer> union = new HashSet<>();
            Stream.of(c1, c2, c3, c4).forEach(c -> union.addAll(c.assignment()));
            assertEquals(Set.of(0, 1, 2, 3), union);
            await(() -> Stream.of(c1, c2, c3, c4)
                    .flatMap(c -> c.committedIds().stream()).distinct().count() == initial.size());
            assertEquals(initial.size(), calls.size());
            assertTrue(calls.values().stream().allMatch(count -> count.get() == 1));
        }

        // 3) Partial multi-partition commit on a single consumer across all 4 partitions.
        List<Event> partialEvents = eventsAcrossPartitions("partial", 4, 2);
        try (var replication = ReplicationFixture.start(topic, KAFKA.aProperties(), KAFKA.bProperties());
             var publisher = ReplicationFixture.ready(RoutedKafkaPublisher.open(
                     PublishConfig.defaults(topic), KAFKA.aProperties(), KAFKA.bProperties()))) {
            for (var event : partialEvents) {
                assertEquals(PublishResult.Status.CONFIRMED,
                        publisher.send(event).toCompletableFuture().get(10, TimeUnit.SECONDS).status());
            }
        }
        Set<String> partialCommitted = new HashSet<>();
        boolean didPartialPrefix = false;
        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties())) {
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (partialCommitted.size() < partialEvents.size() && System.nanoTime() < deadline) {
                var batch = consumer.poll(Duration.ofMillis(200));
                if (batch.isEmpty()) { continue; }
                int commitCount = (!didPartialPrefix && batch.records().size() > 1)
                        ? batch.records().size() / 2
                        : batch.records().size();
                if (commitCount < batch.records().size()) { didPartialPrefix = true; }
                var result = consumer.commit(batch.processedPrefix(commitCount)).toCompletableFuture().join();
                assertEquals(CommitResult.Status.CONFIRMED, result.status());
                for (String id : result.locallyCompletedIds()) {
                    assertTrue(partialCommitted.add(id), "duplicate delivery across partial commit: " + id);
                }
            }
            assertTrue(didPartialPrefix, "expected at least one partial multi-partition commit");
            assertEquals(partialEvents.size(), partialCommitted.size());
        }

        // 4) Manual cluster switch (A -> B) filters all 32 completed events across all 4 partitions and delivers new ones.
        var prepared = new GroupTransition(settings, KAFKA.aProperties(), KAFKA.bProperties(), () -> true).prepare();
        assertEquals(initial.size() + partialEvents.size(), prepared.completionReport().completedIds());
        List<Event> afterSwitch = eventsAcrossPartitions("after", 4, 1);
        try (var target = prepared.startTarget()) {
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (target.status().filteredRecords() < initial.size() + partialEvents.size()
                    && System.nanoTime() < deadline) {
                assertTrue(target.poll(Duration.ofMillis(100)).isEmpty(),
                        "completed event reached target after 4-partition switch");
            }
            assertEquals(0, target.status().deliveredEvents());
            try (var replication = ReplicationFixture.start(topic, KAFKA.aProperties(), KAFKA.bProperties());
                 var publisher = ReplicationFixture.ready(RoutedKafkaPublisher.open(
                         PublishConfig.defaults(topic), KAFKA.aProperties(), KAFKA.bProperties()))) {
                for (var event : afterSwitch) {
                    assertEquals(PublishResult.Status.CONFIRMED,
                            publisher.send(event).toCompletableFuture().get(10, TimeUnit.SECONDS).status());
                }
            }
            Set<String> deliveredAfter = new HashSet<>();
            while (deliveredAfter.size() < afterSwitch.size() && System.nanoTime() < deadline) {
                var batch = target.poll(Duration.ofMillis(100));
                if (batch.isEmpty()) { continue; }
                var commit = target.commit(batch.processed()).toCompletableFuture().join();
                assertEquals(CommitResult.Status.CONFIRMED, commit.status());
                deliveredAfter.addAll(commit.locallyCompletedIds());
            }
            assertEquals(afterSwitch.size(), deliveredAfter.size());
        }

        var allExpected = new ArrayList<Event>();
        allExpected.addAll(initial);
        allExpected.addAll(partialEvents);
        allExpected.addAll(afterSwitch);
        EventAudit.read(KAFKA.aProperties(), List.of(topic), allExpected).requireComplete();
        EventAudit.read(KAFKA.bProperties(), List.of(topic), allExpected).requireComplete();
    }

    @Test
    void oddAndMismatchedPartitionCountsAreExplicitlyRejectedAcrossComponents() throws Exception {
        // Case 1: Odd partition count (3 on both A and B)
        String oddTopic = "odd-part-" + UUID.randomUUID();
        KAFKA.createTopic(oddTopic, 3);
        try (var repair = new RepairService(RepairConfig.defaults(oddTopic), KAFKA.aProperties(), KAFKA.bProperties())) {
            var error = assertThrows(RepairException.class, repair::runOnce);
            assertEquals(RepairException.Reason.INVALID_TOPOLOGY, error.reason());
        }
        try (var replication = new ReplicationService(ReplicationConfig.defaults(oddTopic),
                KAFKA.aProperties(), KAFKA.bProperties())) {
            replication.start();
            await(() -> replication.status().aToB().state() == ReplicationService.State.FAILED
                    && replication.status().bToA().state() == ReplicationService.State.FAILED);
        }
        var oddSettings = ConsumerSettings.defaults(oddTopic, "odd-group-" + UUID.randomUUID());
        assertThrows(IllegalStateException.class,
                () -> new ActiveKafkaConsumer(oddSettings, KAFKA.aProperties(), KAFKA.bProperties()));
        assertThrows(IllegalStateException.class,
                () -> new CompletionReplicator(oddSettings, KAFKA.aProperties(), KAFKA.bProperties()).runOnce());
        try (var publisher = RoutedKafkaPublisher.open(
                new PublishConfig(oddTopic, Duration.ofSeconds(2), 8, 4_096, Duration.ofSeconds(2)),
                KAFKA.aProperties(), KAFKA.bProperties())) {
            var res = publisher.send(new Event("odd-1", "kafka", new byte[] {1}))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(PublishResult.Status.UNKNOWN, res.status());
        }

        // Case 2: Mismatched partition count (4 on A, 2 on B)
        String mismatchTopic = "mismatch-part-" + UUID.randomUUID();
        KafkaPair.createTopicOn(KAFKA.aProperties(), mismatchTopic, 4);
        KafkaPair.createTopicOn(KAFKA.bProperties(), mismatchTopic, 2);
        try (var repair = new RepairService(RepairConfig.defaults(mismatchTopic),
                KAFKA.aProperties(), KAFKA.bProperties())) {
            var error = assertThrows(RepairException.class, repair::runOnce);
            assertEquals(RepairException.Reason.INVALID_TOPOLOGY, error.reason());
        }
        try (var replication = new ReplicationService(ReplicationConfig.defaults(mismatchTopic),
                KAFKA.aProperties(), KAFKA.bProperties())) {
            replication.start();
            await(() -> replication.status().aToB().state() == ReplicationService.State.FAILED
                    && replication.status().bToA().state() == ReplicationService.State.FAILED);
        }
        var mismatchSettings = ConsumerSettings.defaults(mismatchTopic, "mismatch-group-" + UUID.randomUUID());
        assertThrows(IllegalArgumentException.class,
                () -> new CompletionReplicator(mismatchSettings, KAFKA.aProperties(), KAFKA.bProperties()).runOnce());
        assertThrows(RepairException.class,
                () -> new GroupTransition(mismatchSettings, KAFKA.aProperties(), KAFKA.bProperties(), () -> true).prepare());
        try (var publisher = RoutedKafkaPublisher.open(
                new PublishConfig(mismatchTopic, Duration.ofSeconds(2), 8, 4_096, Duration.ofSeconds(2)),
                KAFKA.aProperties(), KAFKA.bProperties())) {
            await(() -> publisher.status().clusterAReaderFailure() != null
                    && publisher.status().clusterBReaderFailure() != null);
            assertNotNull(publisher.status().clusterAReaderFailure());
        }
    }

    private static List<Event> eventsAcrossPartitions(String prefix, int partitionCount, int perPartition) {
        Map<Integer, String> keyByPartition = new HashMap<>();
        for (int i = 0; i < 500 && keyByPartition.size() < partitionCount; i++) {
            String key = "key-" + i;
            int p = new Event("probe", key, new byte[0]).partition(partitionCount);
            keyByPartition.putIfAbsent(p, key);
        }
        assertEquals(partitionCount, keyByPartition.size());
        var events = new ArrayList<Event>(partitionCount * perPartition);
        for (int seq = 0; seq < perPartition; seq++) {
            for (int p = 0; p < partitionCount; p++) {
                String id = prefix + "-p" + p + "-" + seq;
                events.add(new Event(id, keyByPartition.get(p), id.getBytes(StandardCharsets.UTF_8)));
            }
        }
        return events;
    }

    private static boolean stableMembers(Map<String, Object> properties, String groupId, int count) {
        try (Admin admin = Admin.create(properties)) {
            var group = admin.describeConsumerGroups(List.of(groupId)).all()
                    .get(5, TimeUnit.SECONDS).get(groupId);
            return group.groupState() == GroupState.STABLE && group.members().size() == count;
        } catch (Exception ignored) {
            return false;
        }
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            LockSupport.parkNanos(Duration.ofMillis(25).toNanos());
        }
        assertTrue(condition.getAsBoolean(), "condition was not met before deadline");
    }
}
