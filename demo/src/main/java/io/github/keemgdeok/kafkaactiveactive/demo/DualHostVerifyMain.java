package io.github.keemgdeok.kafkaactiveactive.demo;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import io.github.keemgdeok.kafkaactiveactive.consume.ActiveKafkaConsumer;
import io.github.keemgdeok.kafkaactiveactive.consume.CommitResult;
import io.github.keemgdeok.kafkaactiveactive.consume.ConsumerSettings;
import io.github.keemgdeok.kafkaactiveactive.consume.GroupTransition;
import io.github.keemgdeok.kafkaactiveactive.environment.KafkaTopologyVerifier;
import io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishConfig;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishResult;
import io.github.keemgdeok.kafkaactiveactive.publish.RoutedKafkaPublisher;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationConfig;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationService;
import io.github.keemgdeok.kafkaactiveactive.verification.EventAudit;
import io.github.keemgdeok.kafkaactiveactive.verification.EventDataset;
import io.github.keemgdeok.kafkaactiveactive.verification.JsonlEvidence;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;

/**
 * External-oracle verification harness for two independently deployed Kafka hosts.
 *
 * <p>Unlike {@link DemoMain}, this harness never invokes local Docker commands; it talks strictly
 * over the network to {@code --bootstrap-a} and {@code --bootstrap-b}, making it reproducible across
 * two physical hosts/VMs with independent disks and failure domains.
 */
public final class DualHostVerifyMain {
    private static final int WINDOW = 16;

    private DualHostVerifyMain() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.println("Usage: --bootstrap-a hostA:19092 --bootstrap-b hostB:29092 "
                    + "[--partitions 4] [--count 200] [--seed 0] [--mode healthy|interactive-fault] "
                    + "[--report build/reports/dual-host/events.jsonl]");
            return;
        }
        Map<String, String> options = parseOptions(args);
        String bootstrapA = requireOption(options, "bootstrap-a");
        String bootstrapB = requireOption(options, "bootstrap-b");
        int partitions = Integer.parseInt(options.getOrDefault("partitions", "4"));
        int count = Integer.parseInt(options.getOrDefault("count", "200"));
        long seed = Long.parseLong(options.getOrDefault("seed", "0"));
        String mode = options.getOrDefault("mode", "healthy");
        Path reportPath = Path.of(options.getOrDefault("report", "build/reports/dual-host/events.jsonl"));

        if (partitions < 2 || partitions > 256 || (partitions & 1) != 0) {
            throw new IllegalArgumentException("--partitions must be an even integer in 2..256");
        }
        if (count < 4) {
            throw new IllegalArgumentException("--count must be >= 4");
        }
        if (!mode.equals("healthy") && !mode.equals("interactive-fault")) {
            throw new IllegalArgumentException("--mode must be 'healthy' or 'interactive-fault'");
        }

        String suffix = UUID.randomUUID().toString();
        String topic = "kaa-dualhost-" + suffix;
        var settings = new ConsumerSettings(topic, "kaa-dualhost-group-" + suffix, Duration.ofSeconds(10), 100,
                1_000_000, 256L * 1024 * 1024, 1024 * 1024);
        var clusterA = Map.<String, Object>of("bootstrap.servers", bootstrapA);
        var clusterB = Map.<String, Object>of("bootstrap.servers", bootstrapB);

        var topology = KafkaTopologyVerifier.verify(bootstrapA, bootstrapB, Duration.ofSeconds(15));
        createTopic(clusterA, topic, partitions);
        createTopic(clusterB, topic, partitions);

        List<Event> phase1 = EventDataset.generate(count, seed, false);
        List<Event> phase2 = mode.equals("interactive-fault")
                ? EventDataset.generate(Math.max(10, count / 4), seed + 1, false)
                : List.of();
        List<Event> allEvents = new ArrayList<>(phase1.size() + phase2.size());
        allEvents.addAll(phase1);
        allEvents.addAll(phase2);

        Map<String, Event> expectedById = new HashMap<>();
        for (Event event : allEvents) {
            expectedById.put(event.eventId(), event);
        }

        var publishLatencies = new CopyOnWriteArrayList<Long>();
        var replayMs = new AtomicInteger(-1);
        var confirmedPublishes = new AtomicInteger();
        var degradedPublishes = new AtomicInteger();
        SdkMetricsListener metrics = new SdkMetricsListener() {
            @Override public void onPublishCompleted(String t, PublishResult result, Duration latency) {
                publishLatencies.add(latency.toNanos());
                if (result.status() == PublishResult.Status.CONFIRMED) { confirmedPublishes.incrementAndGet(); }
                else if (result.status() == PublishResult.Status.ACCEPTED_DEGRADED) { degradedPublishes.incrementAndGet(); }
            }
            @Override public void onCompletionReplay(String t, String groupId, int completedIds, Duration duration) {
                replayMs.set((int) duration.toMillis());
            }
        };

        var running = new AtomicBoolean(true);
        var stopped = new AtomicBoolean(false);
        var ready = new AtomicBoolean(false);
        var calls = new ConcurrentHashMap<String, AtomicInteger>();
        var committed = ConcurrentHashMap.<String>newKeySet();

        try (var evidence = new JsonlEvidence(reportPath);
             var replication = new ReplicationService(ReplicationConfig.defaults(topic), clusterA, clusterB, metrics);
             var executor = Executors.newSingleThreadExecutor()) {

            var env = new LinkedHashMap<String, Object>();
            env.put("mode", mode);
            env.put("topic", topic);
            env.put("partitions", partitions);
            env.put("count", count);
            env.put("seed", seed);
            env.put("cluster_a", topology.clusterAId());
            env.put("cluster_b", topology.clusterBId());
            env.put("java_version", System.getProperty("java.version"));
            evidence.record("environment", env);

            replication.start();
            Future<?> consumerWorker = executor.submit(() -> {
                try (var consumer = new ActiveKafkaConsumer(settings, clusterB, clusterA, metrics)) {
                    while (running.get()) {
                        var batch = consumer.poll(Duration.ofMillis(100));
                        if (consumer.status().assignedPartitions().size() == partitions) { ready.set(true); }
                        if (batch.isEmpty()) { continue; }
                        for (var delivery : batch.records()) {
                            Event event = delivery.event();
                            if (!event.equals(expectedById.get(event.eventId()))) {
                                throw new IllegalStateException("handler received unexpected event: " + event.eventId());
                            }
                            calls.computeIfAbsent(event.eventId(), ignored -> new AtomicInteger()).incrementAndGet();
                        }
                        var commit = consumer.commit(batch.processed());
                        if (commit.status() == CommitResult.Status.UNKNOWN) {
                            throw new IllegalStateException("uncertain consumer commit during dual-host run");
                        }
                        committed.addAll(commit.locallyCompletedIds());
                    }
                } finally {
                    stopped.set(true);
                }
            });

            long publishStartedAt = System.nanoTime();
            try (var publisher = RoutedKafkaPublisher.open(
                    new PublishConfig(topic, Duration.ofSeconds(5), 128, 1024 * 1024, Duration.ofSeconds(5)),
                    clusterA, clusterB, metrics)) {
                await(() -> ready.get()
                        && publisher.status().clusterAConfirmationReady()
                        && publisher.status().clusterBConfirmationReady(), consumerWorker, Duration.ofSeconds(60));

                publishWindowed(publisher, phase1);
                await(() -> committed.size() >= phase1.size(), consumerWorker, Duration.ofSeconds(120));

                if (mode.equals("interactive-fault")) {
                    var stdin = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
                    System.out.println(">>> INJECT FAULT NOW on Host A (host reboot / iptables partition / volume wipe), then press ENTER to publish outage batch...");
                    stdin.readLine();
                    int degradedBeforeFault = degradedPublishes.get();
                    publishWindowed(publisher, phase2);
                    if (degradedPublishes.get() == degradedBeforeFault) {
                        throw new IllegalStateException("no degraded publish observed; the fault on Host A did not take effect");
                    }
                    await(() -> committed.size() >= allEvents.size(), consumerWorker, Duration.ofSeconds(120));
                    System.out.println(">>> RECOVER Host A NOW (recreate topic if volume wiped), then press ENTER to run GroupTransition and full EventAudit...");
                    stdin.readLine();
                }
            } finally {
                running.set(false);
                consumerWorker.get(60, TimeUnit.SECONDS);
            }
            long publishConsumeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - publishStartedAt);

            var prepared = new GroupTransition(settings, clusterB, clusterA, stopped::get, metrics).prepare();
            try (var target = prepared.startTarget()) {
                long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
                while (target.status().filteredRecords() < allEvents.size() && System.nanoTime() < deadline) {
                    if (!target.poll(Duration.ofMillis(100)).isEmpty()) {
                        throw new IllegalStateException("completed event was redelivered after dual-host switch");
                    }
                }
                if (target.status().filteredRecords() < allEvents.size()) {
                    throw new IllegalStateException("target did not filter all completed records before deadline");
                }
            }

            var auditA = EventAudit.read(clusterA, List.of(topic), allEvents);
            var auditB = EventAudit.read(clusterB, List.of(topic), allEvents);
            auditA.requireComplete();
            auditB.requireComplete();

            var summary = new LinkedHashMap<String, Object>();
            summary.put("accepted_events", allEvents.size());
            summary.put("handler_calls", calls.size());
            summary.put("completed_redeliveries", 0);
            summary.put("publish_confirmed", confirmedPublishes.get());
            summary.put("publish_degraded", degradedPublishes.get());
            summary.put("publish_p50_ms", percentileMs(publishLatencies, 0.50));
            summary.put("publish_p95_ms", percentileMs(publishLatencies, 0.95));
            summary.put("publish_p99_ms", percentileMs(publishLatencies, 0.99));
            summary.put("publish_consume_ms", publishConsumeMs);
            summary.put("target_replay_ms", replayMs.get());
            summary.put("repair_copied_to_a", prepared.dataReport().copiedToB());
            summary.put("completion_copied_to_a", prepared.completionReport().copiedToB());
            summary.put("audit_a_unique", auditA.uniqueEvents());
            summary.put("audit_b_unique", auditB.uniqueEvents());
            evidence.record("success", summary);
        }
    }

    private static void publishWindowed(RoutedKafkaPublisher publisher, List<Event> events) throws Exception {
        for (int from = 0; from < events.size(); from += WINDOW) {
            var batch = new ArrayList<CompletableFuture<PublishResult>>(WINDOW);
            for (Event event : events.subList(from, Math.min(from + WINDOW, events.size()))) {
                batch.add(publisher.send(event).toCompletableFuture());
            }
            for (var future : batch) {
                var result = future.get(15, TimeUnit.SECONDS);
                if (!result.successful()) {
                    throw new IllegalStateException("dual-host publish failed: " + result);
                }
            }
        }
    }

    private static void createTopic(Map<String, Object> properties, String topic, int partitions) throws Exception {
        try (Admin admin = Admin.create(properties)) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1).configs(Map.of(
                    "retention.ms", "-1", "retention.bytes", "-1", "cleanup.policy", "delete"))))
                    .all().get(20, TimeUnit.SECONDS);
        }
    }

    private static void await(BooleanSupplier condition, Future<?> worker, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            if (worker.isDone()) {
                worker.get();
                throw new IllegalStateException("consumer worker stopped unexpectedly");
            }
            LockSupport.parkNanos(Duration.ofMillis(25).toNanos());
        }
        if (!condition.getAsBoolean()) {
            throw new IllegalStateException("dual-host verification timed out after " + timeout);
        }
    }

    private static double percentileMs(List<Long> nanos, double quantile) {
        if (nanos.isEmpty()) { return 0.0; }
        var sorted = new ArrayList<>(nanos);
        Collections.sort(sorted);
        int idx = Math.max(0, Math.min(sorted.size() - 1, (int) Math.ceil(sorted.size() * quantile) - 1));
        return Math.round((sorted.get(idx) / 1_000_000.0) * 100.0) / 100.0;
    }

    private static String requireOption(Map<String, String> options, String name) {
        String value = options.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("missing required option --" + name + "; use --help");
        }
        return value;
    }

    private static Map<String, String> parseOptions(String[] args) {
        Set<String> allowed = Set.of("--bootstrap-a", "--bootstrap-b", "--partitions", "--count",
                "--seed", "--mode", "--report");
        Map<String, String> values = new HashMap<>();
        for (int i = 0; i < args.length; i += 2) {
            if (i + 1 >= args.length || !allowed.contains(args[i])) {
                throw new IllegalArgumentException("invalid argument: " + args[i] + "; use --help");
            }
            values.put(args[i].substring(2), args[i + 1]);
        }
        return values;
    }
}
