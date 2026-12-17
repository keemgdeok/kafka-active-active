package io.github.keemgdeok.kafkaactiveactive.consume;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishConfig;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishResult;
import io.github.keemgdeok.kafkaactiveactive.publish.RoutedKafkaPublisher;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairConfig;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairReport;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairService;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationConfig;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationService;
import io.github.keemgdeok.kafkaactiveactive.support.KafkaPair;
import io.github.keemgdeok.kafkaactiveactive.support.ReplicationFixture;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

@SuppressWarnings("try")
class MetricsAndHeadersIntegrationTest {
    private static final KafkaPair KAFKA = new KafkaPair("metrics-headers-brokers");

    @BeforeAll static void start() { KAFKA.start(); }
    @AfterAll static void stop() throws Exception { KAFKA.close(); }

    @Test
    void customHeadersRoundTripThroughPublishReplicationRepairAndConsumeWithIsolatedMetricsHooks() throws Exception {
        String topic = "headers-metrics-" + UUID.randomUUID();
        KAFKA.createTopic(topic);
        var settings = new ConsumerSettings(topic, "hm-group-" + UUID.randomUUID(),
                Duration.ofSeconds(5), 100, 1_000, 1_000_000, 4_096);

        var published = new CopyOnWriteArrayList<PublishResult.Status>();
        var replicated = new AtomicInteger();
        var repaired = new AtomicInteger();
        var replayed = new AtomicInteger();
        var commits = new CopyOnWriteArrayList<CommitResult.Status>();

        // Listener deliberately throws on every callback to prove full isolation.
        SdkMetricsListener throwingMetrics = new SdkMetricsListener() {
            @Override public void onPublishCompleted(String t, PublishResult result, Duration latency) {
                assertEquals(topic, t);
                assertFalse(latency.isNegative());
                published.add(result.status());
                throw new IllegalStateException("publish listener failure");
            }
            @Override public void onReplicationBatch(String t, String direction, int count, Duration duration) {
                assertEquals(topic, t);
                assertFalse(duration.isNegative());
                replicated.addAndGet(count);
                throw new IllegalStateException("replication listener failure");
            }
            @Override public void onRepairCompleted(String t, RepairReport report, Duration duration) {
                assertEquals(topic, t);
                assertFalse(duration.isNegative());
                repaired.incrementAndGet();
                throw new IllegalStateException("repair listener failure");
            }
            @Override public void onCompletionReplay(String t, String groupId, int completedIds, Duration duration) {
                assertEquals(topic, t);
                assertEquals(settings.groupId(), groupId);
                assertFalse(duration.isNegative());
                replayed.incrementAndGet();
                throw new IllegalStateException("replay listener failure");
            }
            @Override public void onConsumerCommit(String t, String groupId, CommitResult result, Duration duration) {
                assertEquals(topic, t);
                assertEquals(settings.groupId(), groupId);
                assertFalse(duration.isNegative());
                commits.add(result.status());
                throw new IllegalStateException("commit listener failure");
            }
        };

        var headersA = Map.of(
                "traceparent", "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01".getBytes(StandardCharsets.UTF_8),
                "x-tenant", "alpha".getBytes(StandardCharsets.UTF_8));
        var headersB = Map.of(
                "traceparent", "00-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-2222222222222222-01".getBytes(StandardCharsets.UTF_8),
                "x-bin", new byte[] {0, -1, 42});
        var headersRepair = Map.of(
                "traceparent", "00-cccccccccccccccccccccccccccccccc-3333333333333333-01".getBytes(StandardCharsets.UTF_8));

        var evtA = new Event("hdr-a", "kafka", "payload-a".getBytes(StandardCharsets.UTF_8), headersA);
        var evtB = new Event("hdr-b", "hello", "payload-b".getBytes(StandardCharsets.UTF_8), headersB);
        var evtRepair = new Event("hdr-repair", "kafka", "payload-repair".getBytes(StandardCharsets.UTF_8), headersRepair);

        // 1) Publish + streaming replication with throwing metrics listener.
        try (var replication = new ReplicationService(ReplicationConfig.defaults(topic),
                     KAFKA.aProperties(), KAFKA.bProperties(), throwingMetrics);
             var publisher = RoutedKafkaPublisher.open(PublishConfig.defaults(topic),
                     KAFKA.aProperties(), KAFKA.bProperties(), throwingMetrics)) {
            replication.start();
            ReplicationFixture.ready(publisher);
            assertEquals(PublishResult.Status.CONFIRMED,
                    publisher.send(evtA).toCompletableFuture().get(10, TimeUnit.SECONDS).status());
            assertEquals(PublishResult.Status.CONFIRMED,
                    publisher.send(evtB).toCompletableFuture().get(10, TimeUnit.SECONDS).status());
        }

        // 2) Publish one more event without replication so RepairService copies it to B, preserving custom headers.
        try (var publisher = RoutedKafkaPublisher.open(
                new PublishConfig(topic, Duration.ofSeconds(2), 8, 4_096, Duration.ofSeconds(2)),
                KAFKA.aProperties(), KAFKA.bProperties(), throwingMetrics)) {
            assertEquals(PublishResult.Status.ACCEPTED_DEGRADED,
                    publisher.send(evtRepair).toCompletableFuture().get(10, TimeUnit.SECONDS).status());
        }
        try (var repair = new RepairService(RepairConfig.defaults(topic),
                KAFKA.aProperties(), KAFKA.bProperties(), throwingMetrics)) {
            var report = repair.runOnce();
            assertEquals(1, report.copiedToB());
        }

        // 3) Consume from Cluster B (receives evtA via streaming REPLICA, evtB via RAW, evtRepair via repair REPLICA).
        Map<String, Event> received = new HashMap<>();
        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.bProperties(), KAFKA.aProperties(), throwingMetrics)) {
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (received.size() < 3 && System.nanoTime() < deadline) {
                var batch = consumer.poll(Duration.ofMillis(100));
                if (batch.isEmpty()) { continue; }
                for (var delivery : batch.records()) {
                    received.put(delivery.event().eventId(), delivery.event());
                }
                var commit = consumer.commit(batch.processed());
                assertEquals(CommitResult.Status.CONFIRMED, commit.status());
            }
        }
        assertEquals(Map.of(evtA.eventId(), evtA, evtB.eventId(), evtB, evtRepair.eventId(), evtRepair), received);

        // 4) GroupTransition propagates metrics to target consumer and filters completed records.
        var prepared = new GroupTransition(settings, KAFKA.bProperties(), KAFKA.aProperties(),
                () -> true, throwingMetrics).prepare();
        try (var target = prepared.startTarget()) {
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (target.status().filteredRecords() < 3 && System.nanoTime() < deadline) {
                assertTrue(target.poll(Duration.ofMillis(100)).isEmpty());
            }
            assertEquals(0, target.status().deliveredEvents());
        }

        // 5) Verify every metrics hook fired despite throwing exceptions.
        assertEquals(List.of(PublishResult.Status.CONFIRMED, PublishResult.Status.CONFIRMED,
                PublishResult.Status.ACCEPTED_DEGRADED), published);
        assertTrue(replicated.get() >= 2, "expected replication batch metrics");
        assertTrue(repaired.get() >= 2, "expected repair metrics from direct run and GroupTransition");
        assertTrue(replayed.get() >= 2, "expected completion replay metrics on source and target");
        assertFalse(commits.isEmpty());
        assertTrue(commits.stream().allMatch(status -> status == CommitResult.Status.CONFIRMED));
    }
}
