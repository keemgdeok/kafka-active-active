package io.github.keemgdeok.kafkaactiveactive.consume;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;

import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairConfig;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairReport;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairService;
import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;
import io.github.keemgdeok.kafkaactiveactive.support.KafkaPair;
import io.github.keemgdeok.kafkaactiveactive.support.NativeLog;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.LogTruncationException;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.images.builder.Transferable;

/**
 * Broker A loses the unflushed end of P0 after offsets and watermarks past it were stored, as in a power loss.
 * New events then reuse the lost offsets.
 */
class LogTailLossIntegrationTest {
    private static final int WRITTEN = 4;
    private static final int KEPT = 2;
    private static final KafkaPair KAFKA = new KafkaPair("log-tail-loss-brokers");
    private static final String CONSUMED = "tail-consumed-" + UUID.randomUUID();
    private static final String REPAIRED = "tail-repaired-" + UUID.randomUUID();
    private static final String REFILLED = "tail-refilled-" + UUID.randomUUID();
    private static final String SWITCHED = "tail-switched-" + UUID.randomUUID();
    private static final String INTACT = "tail-intact-" + UUID.randomUUID();

    @BeforeAll static void loseTailOfA() throws Exception {
        try (var reservation = new ServerSocket(0)) {
            StorageRecoveryIntegrationTest.pin(KAFKA.a, reservation.getLocalPort());
        }
        KAFKA.start();
        KAFKA.createTopic(CONSUMED);
        for (String topic : List.of(REPAIRED, REFILLED, SWITCHED, INTACT)) { createFiniteTopic(topic); }
        for (String topic : List.of(CONSUMED, REPAIRED, REFILLED, SWITCHED, INTACT)) {
            write(KAFKA.aProperties(), topic, "old-", WRITTEN);
            write(KAFKA.bProperties(), topic, "old-", WRITTEN);
        }
        for (var settings : List.of(infinite(CONSUMED), finite(SWITCHED), finite(INTACT))) {
            try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties())) {
                assertEquals(ids("old-", WRITTEN), consume(consumer, WRITTEN));
            }
        }
        for (String topic : List.of(REPAIRED, REFILLED, SWITCHED, INTACT)) { repair(topic); }

        var truncated = new HashMap<String, byte[]>();
        for (String topic : List.of(CONSUMED, REPAIRED, REFILLED, SWITCHED)) {
            String path = "/tmp/kafka-logs/" + topic + "-0/00000000000000000000.log";
            byte[] log = KAFKA.a.copyFileFromContainer(path, InputStream::readAllBytes);
            truncated.put(path, Arrays.copyOf(log, positionOf(log, KEPT)));
        }
        var docker = KAFKA.a.getDockerClient();
        docker.killContainerCmd(KAFKA.a.getContainerId()).exec();
        await(() -> !docker.inspectContainerCmd(KAFKA.a.getContainerId()).exec().getState().getRunning());
        truncated.forEach((path, log) -> KAFKA.a.copyFileToContainer(Transferable.of(log, 0100666), path));
        docker.startContainerCmd(KAFKA.a.getContainerId()).exec();
        await(() -> {
            try (var admin = Admin.create(KAFKA.aProperties())) {
                return admin.describeCluster().nodes().get(2, TimeUnit.SECONDS).size() == 1;
            }
        });

        for (String topic : List.of(CONSUMED, REPAIRED, SWITCHED, INTACT)) { write(KAFKA.aProperties(), topic, "new-", WRITTEN); }
        write(KAFKA.aProperties(), REFILLED, "new-", WRITTEN - KEPT);
    }

    @AfterAll static void stop() throws Exception { KAFKA.close(); }

    @Test void consumerStopsInsteadOfSkippingEventsAtReusedOffsetsAndTransitionDeliversThem() {
        var settings = infinite(CONSUMED);
        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties())) {
            assertThrows(LogTruncationException.class, () -> consume(consumer, WRITTEN));
        }
        var prepared = new GroupTransition(settings, KAFKA.bProperties(), KAFKA.aProperties(), () -> true).prepare();
        try (var consumer = prepared.startTarget()) {
            assertEquals(ids("new-", WRITTEN), consume(consumer, WRITTEN));
        }
    }

    @Test void finiteRepairComparesTheWholePartitionAgainWhenItsWatermarkWasLost() {
        repair(REPAIRED);
        assertBothSidesHold(REPAIRED, WRITTEN);
    }

    @Test void finiteRepairDetectsALogThatGrewBackToExactlyTheWatermark() {
        repair(REFILLED);
        assertBothSidesHold(REFILLED, WRITTEN - KEPT);
    }

    @Test void finiteTransitionIgnoresATargetOffsetFromTheLostTail() {
        var prepared = new GroupTransition(finite(SWITCHED), KAFKA.bProperties(), KAFKA.aProperties(), () -> true).prepare();
        try (var consumer = prepared.startTarget()) {
            assertEquals(ids("new-", WRITTEN), consume(consumer, WRITTEN));
        }
    }

    @Test void restartWithoutLossIsNotMistakenForTruncation() throws Exception {
        var partition = new TopicPartition(INTACT, 0);
        for (var properties : List.of(KAFKA.aProperties(), KAFKA.bProperties())) {
            try (var admin = Admin.create(properties)) {
                admin.deleteRecords(Map.of(partition, RecordsToDelete.beforeOffset(WRITTEN))).all().get(15, TimeUnit.SECONDS);
            }
        }
        assertEquals(WRITTEN, repair(INTACT).copiedToB());
        var prepared = new GroupTransition(finite(INTACT), KAFKA.bProperties(), KAFKA.aProperties(), () -> true).prepare();
        try (var consumer = prepared.startTarget(); var admin = Admin.create(KAFKA.aProperties())) {
            var offset = admin.listConsumerGroupOffsets(finite(INTACT).groupId()).partitionsToOffsetAndMetadata()
                    .get(15, TimeUnit.SECONDS).get(partition);
            assertEquals(WRITTEN, offset.offset());
            assertTrue(offset.leaderEpoch().isPresent(), "the reused offset must stay verifiable after a switch");
            assertEquals(ids("new-", WRITTEN), consume(consumer, WRITTEN));
        }
    }

    private static void assertBothSidesHold(String topic, int fresh) {
        var expected = ids("old-", WRITTEN);
        expected.addAll(ids("new-", fresh));
        assertEquals(expected, stored(KAFKA.aProperties(), topic));
        assertEquals(expected, stored(KAFKA.bProperties(), topic));
    }

    private static RepairReport repair(String topic) {
        var config = RepairConfig.defaults(topic).withRetentionMode(RetentionMode.FINITE_WINDOW);
        try (var repair = new RepairService(config, KAFKA.aProperties(), KAFKA.bProperties())) { return repair.runOnce(); }
    }

    private static ConsumerSettings infinite(String topic) { return ConsumerSettings.defaults(topic, "group-" + topic); }
    private static ConsumerSettings finite(String topic) { return infinite(topic).withDedupWindow(Duration.ofHours(2)); }

    private static Set<String> consume(ActiveKafkaConsumer consumer, int expected) {
        var seen = new TreeSet<String>();
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (seen.size() < expected && System.nanoTime() < deadline) {
            var batch = consumer.poll(Duration.ofMillis(200));
            if (batch.isEmpty()) { continue; }
            batch.records().forEach(delivery -> seen.add(delivery.event().eventId()));
            assertEquals(CommitResult.Status.CONFIRMED, consumer.commit(batch.processed()).status());
        }
        return seen;
    }

    private static Set<String> stored(Map<String, Object> properties, String topic) {
        return NativeLog.read(properties, topic).stream()
                .map(record -> EventCodec.identity(record, 900_000).id()).collect(Collectors.toCollection(TreeSet::new));
    }

    private static Set<String> ids(String prefix, int count) {
        var ids = new TreeSet<String>();
        for (int i = 0; i < count; i++) { ids.add(prefix + i); }
        return ids;
    }

    private static void write(Map<String, Object> properties, String topic, String prefix, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            NativeLog.write(properties, EventCodec.raw(topic, new Event(prefix + i, "kafka", new byte[] {1}), UUID.randomUUID()));
        }
    }

    /** Each event was written alone, so every record batch starts at its own offset. */
    private static int positionOf(byte[] log, long offset) {
        var buffer = ByteBuffer.wrap(log);
        int position = 0;
        while (buffer.getLong(position) < offset) { position += Long.BYTES + Integer.BYTES + buffer.getInt(position + Long.BYTES); }
        return position;
    }

    private static void createFiniteTopic(String topic) throws Exception {
        for (var properties : List.of(KAFKA.aProperties(), KAFKA.bProperties())) {
            try (var admin = Admin.create(properties)) {
                admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1).configs(Map.of(
                        "cleanup.policy", "delete", "retention.ms", "3600000", "retention.bytes", "-1"))))
                        .all().get(15, TimeUnit.SECONDS);
            }
        }
    }

    private interface Condition { boolean met() throws Exception; }

    private static void await(Condition condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (System.nanoTime() < deadline) {
            try { if (condition.met()) { return; } } catch (Exception waiting) { }
            LockSupport.parkNanos(Duration.ofMillis(100).toNanos());
        }
        throw new AssertionError("broker state did not change before the deadline");
    }
}
