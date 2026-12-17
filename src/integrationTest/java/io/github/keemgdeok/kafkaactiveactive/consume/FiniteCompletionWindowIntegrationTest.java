package io.github.keemgdeok.kafkaactiveactive.consume;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.support.KafkaPair;
import io.github.keemgdeok.kafkaactiveactive.support.NativeLog;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class FiniteCompletionWindowIntegrationTest {
    private static KafkaPair kafka;

    @BeforeAll static void startKafka() {
        kafka = new KafkaPair("finite-completion-window-brokers");
        kafka.start();
    }

    @AfterAll static void stopKafka() throws Exception {
        if (kafka != null) { kafka.close(); }
    }

    @Test void dedupWindowValidationRejectsInfiniteOrTooShortBusinessRetention() throws Exception {
        String infiniteTopic = "infinite-dedup-" + UUID.randomUUID();
        kafka.createTopic(infiniteTopic);
        var tooShortOnInfinite = ConsumerSettings.defaults(infiniteTopic, "g-" + UUID.randomUUID())
                .withDedupWindow(Duration.ofMinutes(10));
        assertThrows(IllegalArgumentException.class,
                () -> new ActiveKafkaConsumer(tooShortOnInfinite, kafka.aProperties(), kafka.bProperties()));
        assertThrows(IllegalArgumentException.class,
                () -> new CompletionReplicator(tooShortOnInfinite, kafka.aProperties(), kafka.bProperties()).runOnce());

        String finiteTopic = "finite-dedup-check-" + UUID.randomUUID();
        createFiniteTopic(finiteTopic, 2, 60_000L);
        // retention.ms=60s + default 5m clockSkewBuffer = 360s required; 2m must fail closed.
        var violatesBuffer = ConsumerSettings.defaults(finiteTopic, "g-" + UUID.randomUUID())
                .withDedupWindow(Duration.ofMinutes(2));
        var error = assertThrows(IllegalArgumentException.class,
                () -> new ActiveKafkaConsumer(violatesBuffer, kafka.aProperties(), kafka.bProperties()));
        assertTrue(error.getMessage().contains("dedupWindow"));

        // Explicit 6m satisfies 60s retention + 5m default clockSkewBuffer.
        var valid = ConsumerSettings.defaults(finiteTopic, "g-" + UUID.randomUUID())
                .withDedupWindow(Duration.ofMinutes(6));
        try (var consumer = new ActiveKafkaConsumer(valid, kafka.aProperties(), kafka.bProperties())) {
            assertEquals(0, consumer.status().completedIds());
        }
    }

    @Test void v1AndV2CoexistExpiredMarkersAreTombstonedAndDefaultModeFailsClosedOnTombstones() throws Exception {
        String topic = "finite-completion-" + UUID.randomUUID();
        String groupId = "finite-group-" + UUID.randomUUID();
        createFiniteTopic(topic, 2, 10_000L);

        var defaultSettings = ConsumerSettings.defaults(topic, groupId);
        var finiteSettings = defaultSettings.withDedupWindow(Duration.ofSeconds(10), Duration.ZERO);

        var v1Event = new Event("evt-v1-keep", "kafka", new byte[] {1, 2});
        var v2Expiring = new Event("evt-v2-expire", "kafka", new byte[] {3, 4});
        var v2Fresh = new Event("evt-v2-fresh", "hello", new byte[] {5, 6});

        // Step 1: Write and complete a v1 marker before enabling finite-window mode.
        writeBoth(topic, v1Event);
        try (var legacy = new ActiveKafkaConsumer(defaultSettings, kafka.aProperties(), kafka.bProperties())) {
            var batch = awaitBatch(legacy);
            assertEquals(List.of(v1Event), batch.records().stream().map(Batch.Delivery::event).toList());
            assertEquals(CommitResult.Status.CONFIRMED, legacy.commit(batch.processed()).status());
        }
        var rawAfterV1 = NativeLog.read(kafka.aProperties(), defaultSettings.completionTopic());
        assertEquals(1, rawAfterV1.size());
        assertEquals(CompletionMarker.V1_BYTES, rawAfterV1.get(0).value().length);
        assertEquals((byte) 1, rawAfterV1.get(0).value()[0]);

        // Step 2: Upgrade to finite-window mode; v1 marker coexists and new completion writes v2 (45 bytes).
        writeBoth(topic, v2Expiring);
        try (var upgraded = new ActiveKafkaConsumer(finiteSettings, kafka.aProperties(), kafka.bProperties())) {
            var batch = awaitBatch(upgraded);
            assertEquals(List.of(v2Expiring), batch.records().stream().map(Batch.Delivery::event).toList());
            assertEquals(CommitResult.Status.CONFIRMED, upgraded.commit(batch.processed()).status());
            assertEquals(2, upgraded.status().completedIds());
        }
        var rawAfterV2 = NativeLog.read(kafka.aProperties(), finiteSettings.completionTopic());
        assertEquals(2, rawAfterV2.size());
        assertEquals(CompletionMarker.V2_BYTES, rawAfterV2.get(1).value().length);
        assertEquals((byte) 2, rawAfterV2.get(1).value()[0]);

        // Step 3: Advance clock past dedupWindow and run CompletionReplicator; v2 marker is tombstoned on both clusters
        // while v1 marker remains non-expirable.
        long futureNowMillis = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();
        var replicator = new CompletionReplicator(finiteSettings, kafka.aProperties(), kafka.bProperties(),
                () -> futureNowMillis);
        var firstSweep = replicator.runOnce();
        assertEquals(1, firstSweep.completedIds());
        assertEquals(0L, firstSweep.copiedToA());
        assertEquals(0L, firstSweep.copiedToB());
        assertEquals(1L, firstSweep.expiredOnA());
        assertEquals(1L, firstSweep.expiredOnB());

        // Second sweep is idempotent (no duplicate tombstones emitted).
        var secondSweep = replicator.runOnce();
        assertEquals(1, secondSweep.completedIds());
        assertEquals(0L, secondSweep.expiredOnA());
        assertEquals(0L, secondSweep.expiredOnB());

        // Step 4: Simulate finite retention evicting the already-committed prefix on partition 0 (beginningOffset=2)
        // and verify cold replay loads only the 1 non-tombstoned marker while delivering new events cleanly.
        deletePrefix(kafka.aProperties(), topic, 0, 2L);
        deletePrefix(kafka.bProperties(), topic, 0, 2L);
        writeBoth(topic, v2Fresh);
        try (var resumed = new ActiveKafkaConsumer(finiteSettings, kafka.aProperties(), kafka.bProperties())) {
            var batch = awaitBatch(resumed);
            assertEquals(List.of(v2Fresh), batch.records().stream().map(Batch.Delivery::event).toList());
            assertEquals(CommitResult.Status.CONFIRMED, resumed.commit(batch.processed()).status());
            // Only v1Event + v2Fresh remain in CompletedIndex (v2Expiring was tombstoned out of heap).
            assertEquals(2, resumed.status().completedIds());
        }

        // Step 5: Default infinite-history mode MUST continue to fail closed on any completion topic tombstone.
        var defaultFailure = assertThrows(IllegalStateException.class,
                () -> new CompletionReplicator(defaultSettings, kafka.aProperties(), kafka.bProperties()).runOnce());
        assertTrue(hasMessage(defaultFailure, "invalid completion marker or tombstone"),
                "expected tombstone rejection in default mode but got: " + defaultFailure);

        try (var defaultConsumer = new ActiveKafkaConsumer(defaultSettings, kafka.aProperties(), kafka.bProperties())) {
            var pollFailure = assertThrows(RuntimeException.class,
                    () -> awaitBatch(defaultConsumer));
            assertTrue(hasMessage(pollFailure, "invalid completion marker or tombstone"),
                    "expected tombstone rejection during default consumer replay but got: " + pollFailure);
        }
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

    private static void writeBoth(String topic, Event event) throws Exception {
        for (var props : List.of(kafka.aProperties(), kafka.bProperties())) {
            NativeLog.write(props, EventCodec.encode(topic, event));
        }
    }

    private static void deletePrefix(Map<String, Object> props, String topic, int partition, long beforeOffset)
            throws Exception {
        try (var admin = Admin.create(props)) {
            admin.deleteRecords(Map.of(new TopicPartition(topic, partition), RecordsToDelete.beforeOffset(beforeOffset)))
                    .all().get(15, TimeUnit.SECONDS);
        }
    }

    private static Batch awaitBatch(ActiveKafkaConsumer consumer) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            var batch = consumer.poll(Duration.ofMillis(100));
            if (!batch.isEmpty()) { return batch; }
        }
        throw new AssertionError("expected non-empty batch before timeout; status=" + consumer.status());
    }

    private static boolean hasMessage(Throwable error, String expectedSubstring) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (current.getMessage() != null && current.getMessage().contains(expectedSubstring)) {
                return true;
            }
        }
        return false;
    }
}
