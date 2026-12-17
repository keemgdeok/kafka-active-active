package io.github.keemgdeok.kafkaactiveactive.consume;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
import java.util.concurrent.TimeUnit;

import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairConfig;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairService;
import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;
import io.github.keemgdeok.kafkaactiveactive.support.KafkaPair;
import io.github.keemgdeok.kafkaactiveactive.support.NativeLog;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class FiniteGroupTransitionIntegrationTest {
    private static KafkaPair kafka;

    @BeforeAll static void startKafka() {
        kafka = new KafkaPair("finite-group-transition-brokers");
        kafka.start();
    }

    @AfterAll static void stopKafka() throws Exception {
        if (kafka != null) { kafka.close(); }
    }

    @ParameterizedTest(name = "partitions={0} finite-retention GroupTransition with non-zero beginning")
    @ValueSource(ints = {2, 4})
    void groupTransitionSucceedsWithNonZeroBeginningAcrossTwoAndFourPartitions(int partitions) throws Exception {
        String topic = "finite-transition-p" + partitions + "-" + UUID.randomUUID();
        String groupId = "finite-transition-group-" + UUID.randomUUID();
        createFiniteTopic(topic, partitions, 60_000L);

        var settings = ConsumerSettings.defaults(topic, groupId).withDedupWindow(Duration.ofMinutes(10));
        var keysByPartition = keysForPartitions(partitions);

        // Phase 1: Write 2 historical events per partition to both clusters, consume on A, and record repair watermarks.
        List<Event> phase1 = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            for (int n = 0; n < 2; n++) {
                var event = new Event("p" + p + "-hist-" + n, keysByPartition.get(p),
                        ("hist-" + p + "-" + n).getBytes(StandardCharsets.UTF_8));
                phase1.add(event);
                writeBoth(topic, event, partitions);
            }
        }
        Set<String> completedIds = new HashSet<>();
        try (var consumerA = new ActiveKafkaConsumer(settings, kafka.aProperties(), kafka.bProperties())) {
            consumeUntil(consumerA, phase1.size(), completedIds);
        }
        assertEquals(phase1.size(), completedIds.size());

        try (var repair = new RepairService(
                RepairConfig.defaults(topic).withRetentionMode(RetentionMode.FINITE_WINDOW),
                kafka.aProperties(), kafka.bProperties())) {
            var report = repair.runOnce();
            assertEquals(0L, report.copiedToA() + report.copiedToB());
        }

        // Advance beginningOffset to 2 on every partition on both clusters (simulating retention eviction of phase 1).
        for (int p = 0; p < partitions; p++) {
            deletePrefix(kafka.aProperties(), topic, p, 2L);
            deletePrefix(kafka.bProperties(), topic, p, 2L);
        }

        // Phase 2: Write 1 already-completed tail event per partition (on both clusters) + 1 uncompleted event per
        // partition (on A only so GroupTransition.prepare() must incrementally repair it onto B).
        List<Event> tailCompleted = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            var event = new Event("p" + p + "-tail-done", keysByPartition.get(p),
                    ("done-" + p).getBytes(StandardCharsets.UTF_8));
            tailCompleted.add(event);
            writeBoth(topic, event, partitions);
        }
        try (var consumerA = new ActiveKafkaConsumer(settings, kafka.aProperties(), kafka.bProperties())) {
            consumeUntil(consumerA, phase1.size() + tailCompleted.size(), completedIds);
        }
        assertEquals(phase1.size() + tailCompleted.size(), completedIds.size());

        Set<String> expectedOnB = new HashSet<>();
        for (int p = 0; p < partitions; p++) {
            var uncompleted = new Event("p" + p + "-uncompleted-b", keysByPartition.get(p),
                    ("uncompleted-" + p).getBytes(StandardCharsets.UTF_8));
            expectedOnB.add(uncompleted.eventId());
            NativeLog.write(kafka.aProperties(), EventCodec.encode(topic, uncompleted, partitions));
        }

        // Switch A -> B: prepare() must use finite incremental repair and position target offsets at beginningOffset=2.
        var transitionToB = new GroupTransition(settings, kafka.aProperties(), kafka.bProperties(), () -> true);
        var preparedB = transitionToB.prepare();
        assertEquals(partitions, preparedB.dataReport().copiedToB());
        for (int p = 0; p < partitions; p++) {
            assertEquals(2L, preparedB.targetResumeOffsets().get(p),
                    "target resume offset should start at retained beginning (2), not 0");
        }

        Set<String> deliveredOnB = new HashSet<>();
        try (var consumerB = preparedB.startTarget()) {
            consumeNewEvents(consumerB, expectedOnB.size(), completedIds, deliveredOnB);
            // Target consumer only filtered the bounded retained tail (1 completed event per partition), never offset 0..1.
            assertEquals(partitions, consumerB.status().filteredRecords());
            assertEquals(expectedOnB.size(), consumerB.status().deliveredEvents());
        }
        assertEquals(expectedOnB, deliveredOnB);

        // Phase 3: Write one new event per partition on B only and switch BACK B -> A.
        // Cluster A already has committed offset 3 on each partition (beginning=2), so resume offset on A advances to 3!
        Set<String> expectedBackOnA = new HashSet<>();
        for (int p = 0; p < partitions; p++) {
            var backEvent = new Event("p" + p + "-back-a", keysByPartition.get(p),
                    ("back-" + p).getBytes(StandardCharsets.UTF_8));
            expectedBackOnA.add(backEvent.eventId());
            NativeLog.write(kafka.bProperties(), EventCodec.encode(topic, backEvent, partitions));
        }

        var transitionBackToA = new GroupTransition(settings, kafka.bProperties(), kafka.aProperties(), () -> true);
        var preparedA = transitionBackToA.prepare();
        for (int p = 0; p < partitions; p++) {
            assertEquals(3L, preparedA.targetResumeOffsets().get(p),
                    "returning to A should skip both deleted prefix [0,2) and previously committed offset 2");
        }

        Set<String> deliveredBackOnA = new HashSet<>();
        try (var consumerA = preparedA.startTarget()) {
            consumeNewEvents(consumerA, expectedBackOnA.size(), completedIds, deliveredBackOnA);
            // Only the 1 already-completed event from phase 2 uncompleted-on-A-but-completed-on-B (offset 3) is filtered!
            assertEquals(partitions, consumerA.status().filteredRecords());
        }
        assertEquals(expectedBackOnA, deliveredBackOnA);
    }

    @Test void crashAndRestartDuringPrepareOrTargetStartupPreservesDedupAndDeliversUncompleted() throws Exception {
        String topic = "finite-transition-crash-" + UUID.randomUUID();
        String groupId = "finite-transition-crash-group-" + UUID.randomUUID();
        createFiniteTopic(topic, 2, 60_000L);

        var settings = ConsumerSettings.defaults(topic, groupId).withDedupWindow(Duration.ofMinutes(10));
        var keys = keysForPartitions(2);

        // Complete 2 events per partition on A, watermark them, and delete prefix [0, 2).
        Set<String> completedIds = new HashSet<>();
        for (int p = 0; p < 2; p++) {
            for (int n = 0; n < 2; n++) {
                writeBoth(topic, new Event("crash-hist-" + p + "-" + n, keys.get(p), new byte[] {(byte) n}), 2);
            }
        }
        try (var consumerA = new ActiveKafkaConsumer(settings, kafka.aProperties(), kafka.bProperties())) {
            consumeUntil(consumerA, 4, completedIds);
        }
        try (var repair = new RepairService(
                RepairConfig.defaults(topic).withRetentionMode(RetentionMode.FINITE_WINDOW),
                kafka.aProperties(), kafka.bProperties())) {
            repair.runOnce();
        }
        for (int p = 0; p < 2; p++) {
            deletePrefix(kafka.aProperties(), topic, p, 2L);
            deletePrefix(kafka.bProperties(), topic, p, 2L);
        }

        // Write 1 completed tail event + 1 uncompleted event per partition.
        for (int p = 0; p < 2; p++) {
            writeBoth(topic, new Event("crash-tail-done-" + p, keys.get(p), new byte[] {10}), 2);
        }
        try (var consumerA = new ActiveKafkaConsumer(settings, kafka.aProperties(), kafka.bProperties())) {
            consumeUntil(consumerA, 6, completedIds);
        }
        Set<String> expectedUncompleted = Set.of("crash-pending-0", "crash-pending-1");
        for (int p = 0; p < 2; p++) {
            NativeLog.write(kafka.aProperties(),
                    EventCodec.encode(topic, new Event("crash-pending-" + p, keys.get(p), new byte[] {20}), 2));
        }

        // Simulate crash #1: prepare() completes, process crashes before startTarget() is ever called.
        var transition = new GroupTransition(settings, kafka.aProperties(), kafka.bProperties(), () -> true);
        var abandoned = transition.prepare();
        assertEquals(Map.of(0, 2L, 1, 2L), abandoned.targetResumeOffsets());

        // Recovery #1: re-run prepare() + startTarget(), then simulate crash #2 AFTER target startup polls
        // records WITHOUT committing!
        var preparedAfterCrash1 = transition.prepare();
        assertEquals(Map.of(0, 2L, 1, 2L), preparedAfterCrash1.targetResumeOffsets());
        try (var crashedTarget = preparedAfterCrash1.startTarget()) {
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            boolean sawUncompleted = false;
            while (System.nanoTime() < deadline && !sawUncompleted) {
                var batch = crashedTarget.poll(Duration.ofMillis(100));
                if (!batch.isEmpty()) {
                    for (var delivery : batch.records()) {
                        assertFalse(completedIds.contains(delivery.event().eventId()),
                                "completed event redelivered before crash: " + delivery.event().eventId());
                    }
                    sawUncompleted = true;
                    // Intentionally close WITHOUT committing to simulate mid-batch crash right after startTarget().
                }
            }
            assertTrue(sawUncompleted, "expected to poll uncompleted event before simulated target crash");
        }

        // Recovery #2: re-run prepare() + startTarget() after target crash; must still deliver all uncompleted
        // events with zero completed redeliveries!
        var recoveredPrepared = transition.prepare();
        assertEquals(Map.of(0, 2L, 1, 2L), recoveredPrepared.targetResumeOffsets());
        Set<String> delivered = new HashSet<>();
        try (var recoveredTarget = recoveredPrepared.startTarget()) {
            consumeNewEvents(recoveredTarget, expectedUncompleted.size(), completedIds, delivered);
        }
        assertEquals(expectedUncompleted, delivered);
    }

    private static Map<Integer, String> keysForPartitions(int partitions) {
        var found = new HashMap<Integer, String>(partitions);
        for (int i = 0; i < 10_000 && found.size() < partitions; i++) {
            String candidate = "key-" + i;
            int p = new Event("probe", candidate, new byte[0]).partition(partitions);
            found.putIfAbsent(p, candidate);
        }
        assertEquals(partitions, found.size());
        return found;
    }

    private static void createFiniteTopic(String topic, int partitions, long retentionMs) throws Exception {
        var configs = Map.of(
                "cleanup.policy", "delete",
                "retention.ms", Long.toString(retentionMs),
                "retention.bytes", "-1");
        for (var props : List.of(kafka.aProperties(), kafka.bProperties())) {
            try (var admin = Admin.create(props)) {
                admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1).configs(configs)))
                        .all().get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static void writeBoth(String topic, Event event, int partitions) throws Exception {
        for (var props : List.of(kafka.aProperties(), kafka.bProperties())) {
            NativeLog.write(props, EventCodec.encode(topic, event, partitions));
        }
    }

    private static void deletePrefix(Map<String, Object> props, String topic, int partition, long beforeOffset)
            throws Exception {
        try (var admin = Admin.create(props)) {
            admin.deleteRecords(Map.of(new TopicPartition(topic, partition), RecordsToDelete.beforeOffset(beforeOffset)))
                    .all().get(15, TimeUnit.SECONDS);
        }
    }

    private static void consumeUntil(ActiveKafkaConsumer consumer, int expectedTotalCompleted, Set<String> seen) {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (seen.size() < expectedTotalCompleted && System.nanoTime() < deadline) {
            var batch = consumer.poll(Duration.ofMillis(100));
            if (batch.isEmpty()) { continue; }
            for (var delivery : batch.records()) {
                assertTrue(seen.add(delivery.event().eventId()),
                        "duplicate delivery of " + delivery.event().eventId());
            }
            assertEquals(CommitResult.Status.CONFIRMED, consumer.commit(batch.processed()).status());
        }
        assertEquals(expectedTotalCompleted, seen.size(), "timed out waiting for completions; status=" + consumer.status());
    }

    private static void consumeNewEvents(ActiveKafkaConsumer consumer, int expectedNew,
                                         Set<String> alreadyCompleted, Set<String> delivered) {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (delivered.size() < expectedNew && System.nanoTime() < deadline) {
            var batch = consumer.poll(Duration.ofMillis(100));
            if (batch.isEmpty()) { continue; }
            for (var delivery : batch.records()) {
                String id = delivery.event().eventId();
                assertFalse(alreadyCompleted.contains(id), "completed event redelivered: " + id);
                assertTrue(delivered.add(id), "duplicate new delivery: " + id);
            }
            assertEquals(CommitResult.Status.CONFIRMED, consumer.commit(batch.processed()).status());
            alreadyCompleted.addAll(delivered);
        }
        assertEquals(expectedNew, delivered.size(), "timed out waiting for target deliveries; status=" + consumer.status());
    }
}
