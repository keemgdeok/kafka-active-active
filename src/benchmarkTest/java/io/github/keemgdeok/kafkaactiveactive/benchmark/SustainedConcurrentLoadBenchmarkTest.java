package io.github.keemgdeok.kafkaactiveactive.benchmark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import eu.rekawek.toxiproxy.model.ToxicDirection;
import io.github.keemgdeok.kafkaactiveactive.consume.CommitResult;
import io.github.keemgdeok.kafkaactiveactive.consume.ConsumerSettings;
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
import io.github.keemgdeok.kafkaactiveactive.support.ManagedConsumer;
import io.github.keemgdeok.kafkaactiveactive.support.ProxyKafkaPair;
import io.github.keemgdeok.kafkaactiveactive.support.ReplicationFixture;
import io.github.keemgdeok.kafkaactiveactive.verification.EventAudit;
import io.github.keemgdeok.kafkaactiveactive.verification.JsonlEvidence;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

@SuppressWarnings("try")
class SustainedConcurrentLoadBenchmarkTest {
    private static final ProxyKafkaPair KAFKA = new ProxyKafkaPair();

    @BeforeAll static void start() throws Exception { KAFKA.start(); }
    @AfterAll static void stop() throws Exception { KAFKA.close(); }

    @Test
    void sustainedConcurrentMultiPublisherRebalanceAndFaultWorkloadPreservesInvariantsWithoutLeaks() throws Exception {
        long seed = BenchmarkSupport.longProperty("kaa.benchmark.seed", 0L);
        int eventCount = BenchmarkSupport.intProperty("kaa.benchmark.loadEvents", 400);
        int rttMs = BenchmarkSupport.intProperty("kaa.benchmark.rttMs", 20);
        int partitions = 4;
        String topic = "bench-load-" + UUID.randomUUID();
        KAFKA.createTopic(topic, partitions);

        int halfRtt = Math.max(0, rttMs / 2);
        if (halfRtt > 0) {
            KAFKA.proxyA.toxics().latency("wan-up", ToxicDirection.UPSTREAM, halfRtt);
            KAFKA.proxyA.toxics().latency("wan-down", ToxicDirection.DOWNSTREAM, halfRtt);
        }

        // Mixed uniform-key (75%) + hot-key (25%) workload.
        List<Event> events = mixedDataset(eventCount, seed);
        int retrySampleCount = Math.max(4, eventCount / 20);

        int threadsBefore = BenchmarkSupport.liveThreadCount();
        long fdsBefore = BenchmarkSupport.openFileDescriptors();

        var publishLatencies = new CopyOnWriteArrayList<Long>();
        var confirmedPublishes = new AtomicInteger();
        var degradedPublishes = new AtomicInteger();
        var replicatedRecords = new AtomicInteger();
        var repairRuns = new AtomicInteger();
        var commitBatches = new AtomicInteger();

        SdkMetricsListener metrics = new SdkMetricsListener() {
            @Override public void onPublishCompleted(String t, PublishResult result, Duration latency) {
                publishLatencies.add(latency.toNanos());
                if (result.status() == PublishResult.Status.CONFIRMED) { confirmedPublishes.incrementAndGet(); }
                else if (result.status() == PublishResult.Status.ACCEPTED_DEGRADED) { degradedPublishes.incrementAndGet(); }
            }
            @Override public void onReplicationBatch(String t, String direction, int count, Duration duration) {
                replicatedRecords.addAndGet(count);
            }
            @Override public void onRepairCompleted(String t, RepairReport report, Duration duration) {
                repairRuns.incrementAndGet();
            }
            @Override public void onConsumerCommit(String t, String groupId, CommitResult result, Duration duration) {
                commitBatches.incrementAndGet();
            }
        };

        var settings = new ConsumerSettings(topic, "bench-group-" + UUID.randomUUID(),
                Duration.ofSeconds(10), 100, 100_000, 64L * 1024 * 1024, 4_096);
        var calls = new ConcurrentHashMap<String, AtomicInteger>();

        try (var evidence = new JsonlEvidence(Path.of("build/reports/benchmarkTest/sustained-load.jsonl"))) {
            var env = BenchmarkSupport.environmentFields();
            env.put("seed", seed);
            env.put("events", eventCount);
            env.put("partitions", partitions);
            env.put("simulated_rtt_ms", rttMs);
            evidence.record("environment", env);

            long startedAt = System.nanoTime();
            var pubConfig = new PublishConfig(topic, Duration.ofSeconds(5), 64, 4_096, Duration.ofSeconds(5));
            var repConfig = ReplicationConfig.defaults(topic);
            var repairConfig = new RepairConfig(topic, Duration.ofSeconds(30), Duration.ofSeconds(5),
                    100_000, 64L * 1024 * 1024, 4_096);

            try (var replication = new ReplicationService(repConfig, KAFKA.aDirect(), KAFKA.bDirect(), metrics);
                 var repair = new RepairService(repairConfig, KAFKA.aDirect(), KAFKA.bDirect(), metrics);
                 var pub1 = RoutedKafkaPublisher.open(pubConfig, KAFKA.aProxied(), KAFKA.bDirect(), metrics);
                 var pub2 = RoutedKafkaPublisher.open(pubConfig, KAFKA.aProxied(), KAFKA.bDirect(), metrics);
                 var c1 = new ManagedConsumer(settings, KAFKA.bDirect(), KAFKA.aProxied(), calls, false);
                 var c2 = new ManagedConsumer(settings, KAFKA.bDirect(), KAFKA.aProxied(), calls, false);
                 var c3 = new ManagedConsumer(settings, KAFKA.bDirect(), KAFKA.aProxied(), calls, false);
                 var c4 = new ManagedConsumer(settings, KAFKA.bDirect(), KAFKA.aProxied(), calls, false);
                 var standby = new ManagedConsumer(settings, KAFKA.bDirect(), KAFKA.aProxied(), calls, false);
                 var pool = Executors.newVirtualThreadPerTaskExecutor()) {

                replication.start();
                ReplicationFixture.ready(pub1);
                ReplicationFixture.ready(pub2);
                repair.start();

                List<ManagedConsumer> consumers = List.of(c1, c2, c3, c4, standby);
                await(() -> consumers.stream().mapToInt(c -> c.assignment().size()).sum() == partitions
                        && consumers.stream().filter(c -> c.assignment().isEmpty()).count() == 1,
                        Duration.ofSeconds(45));

                // Phase 1: Concurrent publishing from 2 publishers across uniform + hot keys (bounded window <= maxPending).
                int firstHalf = eventCount / 2;
                publishConcurrentWindowed(events.subList(0, firstHalf), pub1, pub2, pool, 32);

                // Inject mid-run consumer rebalance: close one active consumer so standby takes over.
                ManagedConsumer toStop = consumers.stream().filter(c -> !c.assignment().isEmpty()).findFirst().orElseThrow();
                toStop.close();
                List<ManagedConsumer> remainingConsumers = consumers.stream().filter(c -> c != toStop).toList();
                await(() -> remainingConsumers.stream().mapToInt(c -> c.assignment().size()).sum() == partitions
                        && remainingConsumers.stream().allMatch(c -> c.assignment().size() == 1),
                        Duration.ofSeconds(45));

                // Inject brief asymmetric proxy outage on Cluster A during Phase 2.
                KAFKA.proxyA.disable();
                int outageEnd = Math.min(eventCount, firstHalf + Math.max(20, eventCount / 8));
                publishConcurrentWindowed(events.subList(firstHalf, outageEnd), pub1, pub2, pool, 32);

                // Heal Cluster A and finish publishing + valid cross-publisher duplicate retries.
                KAFKA.proxyA.enable();
                publishConcurrentWindowed(events.subList(outageEnd, eventCount), pub1, pub2, pool, 32);
                // Valid cross-publisher duplicate retries of already-sent events (same ID, key, payload).
                publishConcurrentWindowed(events.subList(0, retrySampleCount), pub2, pub1, pool, 16);

                // Wait for all unique events to be committed by the consumer group.
                await(() -> Stream.of(c1, c2, c3, c4, standby)
                        .flatMap(c -> c.committedIds().stream()).distinct().count() == eventCount,
                        Duration.ofSeconds(90));
            }

            // Final bounded repair ensures full convergence after transient proxy cut.
            try (var finalRepair = new RepairService(repairConfig, KAFKA.aDirect(), KAFKA.bDirect(), metrics)) {
                finalRepair.runOnce();
            }

            long totalDurationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
            var auditA = EventAudit.read(KAFKA.aDirect(), List.of(topic), events);
            var auditB = EventAudit.read(KAFKA.bDirect(), List.of(topic), events);
            auditA.requireComplete();
            auditB.requireComplete();
            assertEquals(eventCount, calls.size(), "all unique events must be handled");

            // Allow daemon threads from closed Kafka clients a brief settle window, then check for leaks.
            Thread.sleep(500);
            int threadsAfter = BenchmarkSupport.liveThreadCount();
            long fdsAfter = BenchmarkSupport.openFileDescriptors();
            int threadDelta = threadsAfter - threadsBefore;
            long fdDelta = (fdsBefore >= 0 && fdsAfter >= 0) ? (fdsAfter - fdsBefore) : -1L;
            List<String> leakedSdkThreads = Thread.getAllStackTraces().keySet().stream()
                    .map(Thread::getName)
                    .filter(name -> name.startsWith("kaa-")
                            || name.startsWith("kafka-producer-network-thread")
                            || name.startsWith("kafka-admin-client-thread"))
                    .sorted()
                    .toList();

            var summary = new LinkedHashMap<String, Object>();
            summary.put("unique_events", eventCount);
            summary.put("duplicate_retries", retrySampleCount);
            summary.put("duration_ms", totalDurationMs);
            summary.put("publish_confirmed", confirmedPublishes.get());
            summary.put("publish_degraded", degradedPublishes.get());
            summary.put("publish_p50_ms", BenchmarkSupport.percentileMs(publishLatencies, 0.50));
            summary.put("publish_p95_ms", BenchmarkSupport.percentileMs(publishLatencies, 0.95));
            summary.put("publish_p99_ms", BenchmarkSupport.percentileMs(publishLatencies, 0.99));
            summary.put("replicated_records", replicatedRecords.get());
            summary.put("repair_runs", repairRuns.get());
            summary.put("audit_a_physical", auditA.physicalRecords());
            summary.put("audit_b_physical", auditB.physicalRecords());
            summary.put("threads_before", threadsBefore);
            summary.put("threads_after", threadsAfter);
            summary.put("thread_delta", threadDelta);
            summary.put("leaked_sdk_threads", leakedSdkThreads.size());
            summary.put("fds_before", fdsBefore);
            summary.put("fds_after", fdsAfter);
            summary.put("fd_delta", fdDelta);
            summary.put("used_heap_mib", BenchmarkSupport.settledUsedHeapBytes() / (1024L * 1024L));
            evidence.record("sustained_load_summary", summary);

            assertTrue(leakedSdkThreads.isEmpty(), "leaked SDK/Kafka threads after close: " + leakedSdkThreads);
            if (fdDelta >= 0) {
                assertTrue(fdDelta <= 64, "unexpected file descriptor leak: delta=" + fdDelta);
            }
        } finally {
            KAFKA.heal();
        }
    }

    private static void publishConcurrentWindowed(List<Event> batch, RoutedKafkaPublisher first,
                                                  RoutedKafkaPublisher second, java.util.concurrent.ExecutorService pool,
                                                  int window) throws Exception {
        for (int from = 0; from < batch.size(); from += window) {
            var slice = batch.subList(from, Math.min(from + window, batch.size()));
            var futures = new ArrayList<CompletableFuture<PublishResult>>(slice.size());
            for (int i = 0; i < slice.size(); i++) {
                var event = slice.get(i);
                var publisher = (i % 2 == 0) ? first : second;
                futures.add(CompletableFuture.supplyAsync(
                        () -> publisher.send(event).toCompletableFuture().join(), pool));
            }
            for (var f : futures) {
                var res = f.get(30, TimeUnit.SECONDS);
                assertTrue(res.successful(), "publish failed: " + res);
            }
        }
    }

    private static List<Event> mixedDataset(int count, long seed) {
        Random random = new Random(seed);
        var events = new ArrayList<Event>(count);
        for (int i = 0; i < count; i++) {
            String key = (i % 4 == 0) ? "hot-key" : "uniform-" + random.nextInt(64);
            byte[] payload = ByteBuffer.allocate(128).putLong(seed).putInt(i).putLong(random.nextLong()).array();
            events.add(new Event("load-" + seed + "-" + i, key, payload));
        }
        return List.copyOf(events);
    }

    private static void await(BooleanSupplier condition, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            LockSupport.parkNanos(Duration.ofMillis(25).toNanos());
        }
        assertTrue(condition.getAsBoolean(), "benchmark condition was not met within " + timeout);
    }
}
