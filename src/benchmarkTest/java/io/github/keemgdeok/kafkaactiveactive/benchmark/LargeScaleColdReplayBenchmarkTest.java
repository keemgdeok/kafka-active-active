package io.github.keemgdeok.kafkaactiveactive.benchmark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.github.keemgdeok.kafkaactiveactive.consume.ActiveKafkaConsumer;
import io.github.keemgdeok.kafkaactiveactive.consume.CommitResult;
import io.github.keemgdeok.kafkaactiveactive.consume.CompletionReplicator;
import io.github.keemgdeok.kafkaactiveactive.consume.ConsumerSettings;
import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.support.KafkaPair;
import io.github.keemgdeok.kafkaactiveactive.support.NativeLog;
import io.github.keemgdeok.kafkaactiveactive.verification.JsonlEvidence;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

@SuppressWarnings("try")
class LargeScaleColdReplayBenchmarkTest {
    private static final KafkaPair KAFKA = new KafkaPair("benchmark-replay-brokers");

    @BeforeAll static void start() { KAFKA.start(); }
    @AfterAll static void stop() throws Exception { KAFKA.close(); }

    @Test
    void coldReplayMeasuresLatencyAndHeapAcrossConfiguredScalesAndEnforcesFailClosedLimits() throws Exception {
        List<Integer> scales = BenchmarkSupport.intListProperty("kaa.benchmark.replayScales", List.of(10_000, 100_000));
        try (var evidence = new JsonlEvidence(Path.of("build/reports/benchmarkTest/cold-replay.jsonl"))) {
            var env = BenchmarkSupport.environmentFields();
            env.put("scales", scales.toString());
            evidence.record("environment", env);

            for (int entries : scales) {
                measureScale(entries, evidence);
            }
            verifyFailClosedBoundaries(evidence);
        }
    }

    private void measureScale(int entries, JsonlEvidence evidence) throws Exception {
        String topic = "bench-replay-" + entries + "-" + UUID.randomUUID();
        KAFKA.createTopic(topic, 2);
        var settings = new ConsumerSettings(topic, "bench-replay-group-" + entries + "-" + UUID.randomUUID(),
                Duration.ofSeconds(15), 100, Math.max(1_000_000, entries + 1), 256L * 1024 * 1024, 4_096, Duration.ofMinutes(5));
        createCompletionTopic(KAFKA.aProperties(), settings.completionTopic(), 2);
        createCompletionTopic(KAFKA.bProperties(), settings.completionTopic(), 2);

        long seedStart = System.nanoTime();
        CompletableFuture<Void> seedA = CompletableFuture.runAsync(() -> seedMarkers(KAFKA.aProperties(), settings.completionTopic(), entries));
        CompletableFuture<Void> seedB = CompletableFuture.runAsync(() -> seedMarkers(KAFKA.bProperties(), settings.completionTopic(), entries));
        CompletableFuture.allOf(seedA, seedB).get(120, TimeUnit.SECONDS);
        long seedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - seedStart);

        // Append one fresh uncompleted event on Cluster A so we measure time-to-first-delivery.
        Event fresh = new Event("fresh-after-" + entries, "kafka", new byte[] {1, 2, 3, 4});
        NativeLog.write(KAFKA.aProperties(), EventCodec.raw(topic, fresh, UUID.randomUUID()));

        long heapBefore = BenchmarkSupport.settledUsedHeapBytes();
        var replayDuration = new AtomicReference<Duration>();
        var replayIds = new AtomicReference<Integer>();
        SdkMetricsListener metrics = new SdkMetricsListener() {
            @Override public void onCompletionReplay(String t, String groupId, int completedIds, Duration duration) {
                replayIds.set(completedIds);
                replayDuration.set(duration);
            }
        };

        long openAt = System.nanoTime();
        long timeToFirstDeliveryMs;
        long heapWithIndex;
        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties(), metrics)) {
            long deadline = System.nanoTime() + Duration.ofMinutes(3).toNanos();
            Event delivered = null;
            while (delivered == null && System.nanoTime() < deadline) {
                var batch = consumer.poll(Duration.ofMillis(200));
                if (!batch.isEmpty()) {
                    assertEquals(1, batch.records().size());
                    delivered = batch.records().getFirst().event();
                    assertEquals(CommitResult.Status.CONFIRMED, consumer.commit(batch.processed()).status());
                }
            }
            assertEquals(fresh, delivered);
            timeToFirstDeliveryMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - openAt);
            assertEquals(entries + 1, consumer.status().completedIds());
            heapWithIndex = BenchmarkSupport.settledUsedHeapBytes();
        }

        long replayMs = replayDuration.get() != null ? replayDuration.get().toMillis() : -1L;
        assertEquals(entries, replayIds.get());
        long heapDeltaBytes = Math.max(0L, heapWithIndex - heapBefore);
        double bytesPerEntry = entries > 0 ? (double) heapDeltaBytes / entries : 0.0;

        // Also measure CompletionReplicator cold merge across both clusters (2 * entries scanned).
        long mergeStart = System.nanoTime();
        var report = new CompletionReplicator(settings, KAFKA.aProperties(), KAFKA.bProperties()).runOnce();
        long mergeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - mergeStart);
        assertEquals(entries + 1, report.completedIds());
        assertEquals(0L, report.copiedToA());
        assertEquals(0L, report.copiedToB());

        // Extrapolate 1,000,000-entry envelope from measured linear scan and heap delta.
        double scaleTo1M = 1_000_000.0 / entries;
        long projected1MReplayMs = Math.round(replayMs * scaleTo1M);
        long projected1MHeapMiB = Math.round((heapDeltaBytes * scaleTo1M) / (1024.0 * 1024.0));

        var result = new LinkedHashMap<String, Object>();
        result.put("entries", entries);
        result.put("seed_ms", seedMs);
        result.put("replay_ms", replayMs);
        result.put("time_to_first_delivery_ms", timeToFirstDeliveryMs);
        result.put("replicator_merge_ms", mergeMs);
        result.put("heap_before_mib", heapBefore / (1024L * 1024L));
        result.put("heap_with_index_mib", heapWithIndex / (1024L * 1024L));
        result.put("heap_delta_bytes", heapDeltaBytes);
        result.put("measured_bytes_per_entry", Math.round(bytesPerEntry * 10.0) / 10.0);
        result.put("projected_1m_replay_ms", projected1MReplayMs);
        result.put("projected_1m_heap_mib", projected1MHeapMiB);
        evidence.record("cold_replay_scale", result);
    }

    private void verifyFailClosedBoundaries(JsonlEvidence evidence) throws Exception {
        String topic = "bench-limits-" + UUID.randomUUID();
        KAFKA.createTopic(topic, 2);
        String group = "bench-limits-group-" + UUID.randomUUID();
        var base = new ConsumerSettings(topic, group, Duration.ofSeconds(5), 100, 1_000, 1_000_000, 4_096);
        createCompletionTopic(KAFKA.aProperties(), base.completionTopic(), 2);
        seedMarkers(KAFKA.aProperties(), base.completionTopic(), 200);
        NativeLog.write(KAFKA.aProperties(), EventCodec.raw(topic, new Event("evt-fresh", "kafka", new byte[] {1}), UUID.randomUUID()));

        // 1) Entry limit exceeded -> fails closed before delivering anything.
        var entryLimited = new ConsumerSettings(topic, group, Duration.ofSeconds(5), 100, 50, 10_000_000, 4_096);
        assertFailClosed(entryLimited, "completion index limit exceeded");

        // 2) Byte limit exceeded -> fails closed before delivering anything.
        var byteLimited = new ConsumerSettings(topic, group, Duration.ofSeconds(5), 100, 10_000, 4_096, 4_096);
        assertFailClosed(byteLimited, "completion index limit exceeded");

        // 3) Tight replayTimeout (1ms) exceeded -> fails closed cleanly.
        var timeLimited = new ConsumerSettings(topic, group, Duration.ofSeconds(5), 100, 10_000, 10_000_000, 4_096,
                Duration.ofMillis(1));
        assertFailClosed(timeLimited, "completion replay deadline elapsed");

        evidence.record("fail_closed_boundaries", Map.of(
                "entry_limit_checked", true,
                "byte_limit_checked", true,
                "replay_timeout_checked", true));
    }

    private void assertFailClosed(ConsumerSettings settings, String expectedCauseMessage) {
        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties())) {
            RuntimeException thrown = assertThrows(RuntimeException.class, () -> {
                long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                while (System.nanoTime() < deadline) {
                    consumer.poll(Duration.ofMillis(100));
                }
            });
            boolean matched = false;
            for (Throwable cause = thrown; cause != null; cause = cause.getCause()) {
                if (cause instanceof IllegalStateException && expectedCauseMessage.equals(cause.getMessage())) {
                    matched = true;
                    break;
                }
            }
            assertTrue(matched, "expected cause '" + expectedCauseMessage + "' in " + thrown);
            assertEquals(0L, consumer.status().deliveredEvents());
        }
    }

    private static void createCompletionTopic(Map<String, Object> properties, String topic, int partitions) throws Exception {
        try (Admin admin = Admin.create(properties)) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1).configs(Map.of(
                    "cleanup.policy", "compact", "retention.ms", "-1", "retention.bytes", "-1"))))
                    .all().get(15, TimeUnit.SECONDS);
        }
    }

    private static void seedMarkers(Map<String, Object> properties, String completionTopic, int count) {
        var config = new HashMap<String, Object>(properties);
        config.put("key.serializer", ByteArraySerializer.class.getName());
        config.put("value.serializer", ByteArraySerializer.class.getName());
        config.put("acks", "all");
        config.put("enable.idempotence", true);
        config.put("linger.ms", 10);
        config.put("batch.size", 65_536);
        config.put("compression.type", "lz4");
        config.put("buffer.memory", 64L * 1024 * 1024);

        byte[] hash = new byte[32];
        try (var producer = new KafkaProducer<byte[], byte[]>(config)) {
            var pending = new ArrayList<Future<RecordMetadata>>(2_000);
            for (int i = 0; i < count; i++) {
                int partition = i & 1;
                String id = "replay-seed-" + i;
                byte[] value = ByteBuffer.allocate(37).put((byte) 1).putInt(partition).put(hash).array();
                pending.add(producer.send(new ProducerRecord<>(completionTopic, partition,
                        id.getBytes(StandardCharsets.UTF_8), value)));
                if (pending.size() >= 2_000) {
                    flushPending(pending);
                }
            }
            flushPending(pending);
        }
    }

    private static void flushPending(List<Future<RecordMetadata>> pending) {
        try {
            for (var future : pending) {
                future.get(30, TimeUnit.SECONDS);
            }
        } catch (Exception failure) {
            throw new IllegalStateException("failed to seed completion markers", failure);
        }
        pending.clear();
    }
}
