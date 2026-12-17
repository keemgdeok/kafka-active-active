package io.github.keemgdeok.kafkaactiveactive.repair;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishConfig;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishResult;
import io.github.keemgdeok.kafkaactiveactive.publish.RoutedKafkaPublisher;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationConfig;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationService;
import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;
import io.github.keemgdeok.kafkaactiveactive.support.KafkaPair;
import io.github.keemgdeok.kafkaactiveactive.support.NativeLog;
import io.github.keemgdeok.kafkaactiveactive.support.ReplicationFixture;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

@SuppressWarnings("try")
class FiniteRetentionRepairIntegrationTest {
    private static final KafkaPair KAFKA = new KafkaPair("finite-repair-brokers");

    @BeforeAll static void start() { KAFKA.start(); }
    @AfterAll static void stop() throws Exception { KAFKA.close(); }

    @Test
    void incrementalWatermarksAllowDeletedConvergedPrefixAndFailClosedOnUnverifiedDeletion() throws Exception {
        String topic = "finite-repair-" + UUID.randomUUID();
        int partitions = 4;
        createFiniteTopic(KAFKA.aProperties(), topic, partitions, 3_600_000L);
        createFiniteTopic(KAFKA.bProperties(), topic, partitions, 3_600_000L);

        // 1) Default INFINITE mode rejects finite-retention topics (backward compatibility).
        try (var infinite = new RepairService(RepairConfig.defaults(topic), KAFKA.aProperties(), KAFKA.bProperties())) {
            var error = assertThrows(RepairException.class, infinite::runOnce);
            assertEquals(RepairException.Reason.INVALID_TOPOLOGY, error.reason());
        }

        // 2) Publish + streaming replication in FINITE_WINDOW mode across all 4 partitions.
        var finiteRepConfig = ReplicationConfig.defaults(topic).withRetentionMode(RetentionMode.FINITE_WINDOW);
        var finitePubConfig = PublishConfig.defaults(topic).withRetentionMode(RetentionMode.FINITE_WINDOW);
        var finiteRepairConfig = RepairConfig.defaults(topic).withRetentionMode(RetentionMode.FINITE_WINDOW);

        List<Event> batch1 = eventsAcrossPartitions("b1", partitions, 2);
        try (var replication = new ReplicationService(finiteRepConfig, KAFKA.aProperties(), KAFKA.bProperties());
             var publisher = RoutedKafkaPublisher.open(finitePubConfig, KAFKA.aProperties(), KAFKA.bProperties())) {
            replication.start();
            ReplicationFixture.ready(publisher);
            for (var event : batch1) {
                assertEquals(PublishResult.Status.CONFIRMED,
                        publisher.send(event).toCompletableFuture().get(10, TimeUnit.SECONDS).status());
            }
        }

        // 3) Run finite repair to persist generation-scoped watermarks across all 4 partitions.
        RepairReport firstReport;
        try (var repair = new RepairService(finiteRepairConfig, KAFKA.aProperties(), KAFKA.bProperties())) {
            firstReport = repair.runOnce();
            assertEquals(batch1.size(), firstReport.uniqueEvents());
            assertEquals(0L, firstReport.copiedToA());
            assertEquals(0L, firstReport.copiedToB());
        }

        // 4) Advance beginningOffset > 0 up to the verified watermark on BOTH clusters via deleteRecords.
        deleteUpTo(KAFKA.aProperties(), topic, firstReport.clusterA());
        deleteUpTo(KAFKA.bProperties(), topic, firstReport.clusterB());

        // 5) Write batch 2 one-sided (no streaming replication) and verify incremental repair copies only batch 2 without ping-pong.
        List<Event> batch2 = eventsAcrossPartitions("b2", partitions, 1);
        for (var event : batch2) {
            var target = (event.partition(partitions) % 2 == 0) ? KAFKA.aProperties() : KAFKA.bProperties();
            NativeLog.write(target, EventCodec.raw(topic, event, UUID.randomUUID(), partitions));
        }

        RepairReport secondReport;
        try (var repair = new RepairService(finiteRepairConfig, KAFKA.aProperties(), KAFKA.bProperties())) {
            secondReport = repair.runOnce();
            assertEquals(batch2.size(), secondReport.uniqueEvents());
            assertEquals(2L, secondReport.copiedToA());
            assertEquals(2L, secondReport.copiedToB());
            assertTrue(secondReport.clusterA().partitions().values().stream().allMatch(b -> b.beginning() > 0));
            assertTrue(secondReport.clusterB().partitions().values().stream().allMatch(b -> b.beginning() > 0));

            // Repeated run must NOT ping-pong the REPLICA copies back!
            var thirdReport = repair.runOnce();
            assertEquals(0L, thirdReport.copiedToA());
            assertEquals(0L, thirdReport.copiedToB());
        }

        // 6) Delete PAST the verified watermark (unverified event deleted) -> fail closed with LOG_CHANGED!
        Event unverified = eventsAcrossPartitions("unverified", partitions, 1).getFirst();
        NativeLog.write(KAFKA.aProperties(), EventCodec.raw(topic, unverified, UUID.randomUUID(), partitions));
        int p = unverified.partition(partitions);
        long unverifiedEnd = NativeLog.read(KAFKA.aProperties(), topic).stream()
                .filter(r -> r.partition() == p)
                .mapToLong(r -> r.offset() + 1)
                .max().orElseThrow();
        try (Admin admin = Admin.create(KAFKA.aProperties())) {
            admin.deleteRecords(Map.of(new TopicPartition(topic, p), RecordsToDelete.beforeOffset(unverifiedEnd)))
                    .all().get(15, TimeUnit.SECONDS);
        }
        try (var repair = new RepairService(finiteRepairConfig, KAFKA.aProperties(), KAFKA.bProperties())) {
            var error = assertThrows(RepairException.class, repair::runOnce);
            assertEquals(RepairException.Reason.LOG_CHANGED, error.reason());
        }
    }

    @Test
    void topicRecreationIgnoresOldWatermarksAndRestoresRetainedHistory() throws Exception {
        String topic = "finite-recreate-" + UUID.randomUUID();
        createFiniteTopic(KAFKA.aProperties(), topic, 2, 3_600_000L);
        createFiniteTopic(KAFKA.bProperties(), topic, 2, 3_600_000L);
        var finiteRepairConfig = RepairConfig.defaults(topic).withRetentionMode(RetentionMode.FINITE_WINDOW);

        Event e0 = new Event("rec-0", "kafka", "v0".getBytes(StandardCharsets.UTF_8));
        Event e1 = new Event("rec-1", "hello", "v1".getBytes(StandardCharsets.UTF_8));
        NativeLog.write(KAFKA.aProperties(), EventCodec.raw(topic, e0, UUID.randomUUID()));
        NativeLog.write(KAFKA.bProperties(), EventCodec.raw(topic, e1, UUID.randomUUID()));

        RepairReport before;
        try (var repair = new RepairService(finiteRepairConfig, KAFKA.aProperties(), KAFKA.bProperties())) {
            before = repair.runOnce();
            repair.runOnce();
        }

        // Recreate topic on Cluster B (new topicId).
        try (Admin admin = Admin.create(KAFKA.bProperties())) {
            admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
        }
        createFiniteTopic(KAFKA.bProperties(), topic, 2, 3_600_000L);

        // Old watermarks belong to the old (A, B) topicId pair and must be ignored -> full copy from A restores both events!
        try (var repair = new RepairService(finiteRepairConfig, KAFKA.aProperties(), KAFKA.bProperties())) {
            var after = repair.runOnce();
            assertNotEquals(before.clusterB().topicId(), after.clusterB().topicId());
            assertEquals(2, after.uniqueEvents());
            assertEquals(2L, after.copiedToB());
        }
        assertEquals(2, NativeLog.read(KAFKA.bProperties(), topic).size());
    }

    private static void deleteUpTo(Map<String, Object> properties, String topic, RepairReport.LogBoundary boundary) throws Exception {
        var deletions = new HashMap<TopicPartition, RecordsToDelete>();
        boundary.partitions().forEach((partition, bounds) ->
                deletions.put(new TopicPartition(topic, partition), RecordsToDelete.beforeOffset(bounds.end())));
        try (Admin admin = Admin.create(properties)) {
            admin.deleteRecords(deletions).all().get(15, TimeUnit.SECONDS);
        }
    }

    private static void createFiniteTopic(Map<String, Object> properties, String topic, int partitions, long retentionMs) throws Exception {
        try (Admin admin = Admin.create(properties)) {
            var created = admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1).configs(Map.of(
                    "cleanup.policy", "delete",
                    "retention.ms", Long.toString(retentionMs),
                    "retention.bytes", "-1"))));
            created.all().get(15, TimeUnit.SECONDS);
            var topicId = created.topicId(topic).get(15, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (System.nanoTime() < deadline) {
                try {
                    var desc = admin.describeTopics(List.of(topic)).allTopicNames().get(5, TimeUnit.SECONDS).get(topic);
                    if (topicId.equals(desc.topicId())
                            && desc.partitions().stream().allMatch(p -> p.leader() != null && p.leader().id() >= 0)) {
                        return;
                    }
                } catch (Exception waiting) { }
                LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
            }
            throw new AssertionError("finite topic metadata did not become ready: " + topic);
        }
    }

    private static List<Event> eventsAcrossPartitions(String prefix, int partitionCount, int perPartition) {
        Map<Integer, String> keys = new HashMap<>();
        for (int i = 0; i < 500 && keys.size() < partitionCount; i++) {
            String key = "fk-" + i;
            keys.putIfAbsent(new Event("p", key, new byte[0]).partition(partitionCount), key);
        }
        var events = new ArrayList<Event>(partitionCount * perPartition);
        for (int seq = 0; seq < perPartition; seq++) {
            for (int p = 0; p < partitionCount; p++) {
                String id = prefix + "-p" + p + "-" + seq;
                events.add(new Event(id, keys.get(p), id.getBytes(StandardCharsets.UTF_8)));
            }
        }
        return events;
    }
}
