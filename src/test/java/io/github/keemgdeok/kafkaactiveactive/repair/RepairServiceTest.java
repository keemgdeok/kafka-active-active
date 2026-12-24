package io.github.keemgdeok.kafkaactiveactive.repair;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.publish.RoutedKafkaPublisher;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;

class RepairServiceTest {
    private final AtomicLong clock = new AtomicLong();
    private final FakeLog a = new FakeLog("a");
    private final FakeLog b = new FakeLog("b");

    private RepairService service(int maxEntries, long maxBytes) {
        return new RepairService(new RepairConfig("events", Duration.ofSeconds(30), Duration.ofSeconds(1),
                maxEntries, maxBytes, 1_024), deadline -> a, deadline -> b, clock::get);
    }

    @Test
    void repairsTheUnionFromEitherSourceAndRepeatedRunsDoNotGrowLogs() {
        a.add("a-original", "kafka", "a");
        b.add("b-original", "hello", "b");
        a.add("both", "kafka", "c");
        b.add("both", "kafka", "c");
        try (var repair = service(100, 100_000)) {
            var first = repair.runOnce();
            assertEquals(3, first.uniqueEvents());
            assertEquals(1, first.copiedToA());
            assertEquals(1, first.copiedToB());
            assertEquals(2, first.clusterA().partitions().get(0).end());
            assertEquals(1, first.clusterB().partitions().get(0).end());
            assertEquals(3, a.records.size());
            assertEquals(3, b.records.size());
            for (int i = 0; i < 5; i++) {
                var repeated = repair.runOnce();
                assertEquals(0, repeated.copiedToA() + repeated.copiedToB());
                assertNotEquals(first.runId(), repeated.runId());
            }
            assertEquals(3, a.records.size());
            assertEquals(3, b.records.size());
            assertNotNull(repair.status().lastCompleted());
            assertFalse(repair.status().running());
        }
    }

    @Test
    void quiescentAndOneSidedRepairsSkipCopyScansForSidesWithNoMissingEvents() {
        a.add("only-on-a", "kafka", "value");
        try (var repair = service(100, 100_000)) {
            var oneSided = repair.runOnce();
            assertEquals(0, oneSided.copiedToA());
            assertEquals(1, oneSided.copiedToB());
            assertEquals(3, a.scans);
            assertEquals(2, b.scans);

            a.scans = 0;
            b.scans = 0;
            var quiescent = repair.runOnce();
            assertEquals(0, quiescent.copiedToA() + quiescent.copiedToB());
            assertEquals(2, a.scans);
            assertEquals(2, b.scans);
        }
    }

    @Test
    void sameIdDifferentPayloadStopsBeforeAnyCopies() {
        a.add("missing", "kafka", "ok");
        a.add("conflict", "hello", "a");
        b.add("conflict", "hello", "b");
        try (var repair = service(100, 100_000)) {
            assertReason(RepairException.Reason.CONFLICT, repair::runOnce);
            assertEquals(2, a.records.size());
            assertEquals(1, b.records.size());
            assertEquals(RepairException.Reason.CONFLICT, repair.status().lastFailure().reason());
            assertEquals("event ID reused with a different key, payload or partition: id=conflict, partition=1, offset=0",
                    repair.status().lastFailure().message());
        }
    }

    @Test
    void sameIdDifferentKeyIsAlsoAConflict() {
        a.add("conflict", "kafka", "same payload");
        b.add("conflict", "hello", "same payload");
        try (var repair = service(100, 100_000)) {
            assertReason(RepairException.Reason.CONFLICT, repair::runOnce);
            assertEquals(1, a.records.size());
            assertEquals(1, b.records.size());
        }
    }

    @Test
    void identicalDuplicatesAreIndexedOnceAndCopiedOnce() {
        a.add("same", "kafka", "value");
        a.add("same", "kafka", "value");
        try (var repair = service(1, 100_000)) {
            var report = repair.runOnce();
            assertEquals(1, report.uniqueEvents());
            assertEquals(2, report.indexedRecords());
            assertEquals(1, report.copiedToB());
            assertEquals(1, b.records.size());
            assertEquals(0, repair.runOnce().copiedToB());
        }
    }

    @Test
    void batchedCopyDeduplicatesAcrossBatchBoundariesAndRespectsByteCap() {
        for (int i = 0; i < 70; i++) {
            a.add("evt-" + i, i % 2 == 0 ? "kafka" : "hello", "v-" + i);
            if (i == 64) {
                a.add("evt-0", "kafka", "v-0");
                a.add("evt-64", "kafka", "v-64");
            }
        }
        try (var repair = service(200, 1_000_000)) {
            var report = repair.runOnce();
            assertEquals(70, report.uniqueEvents());
            assertEquals(72, report.indexedRecords());
            assertEquals(70, report.copiedToB());
            assertEquals(70, b.records.size());
            assertEquals(List.of(64, 6), b.batchSizes);
            assertEquals(0, repair.runOnce().copiedToB());
        }

        var largeA = new FakeLog("large-a");
        var largeB = new FakeLog("large-b");
        byte[] payload600k = new byte[600_000];
        largeA.addBytes("big-1", "kafka", payload600k);
        largeA.addBytes("big-2", "hello", payload600k);
        largeA.addBytes("small-3", "kafka", new byte[] {1});
        try (var repair = new RepairService(new RepairConfig("events", Duration.ofSeconds(30), Duration.ofSeconds(1),
                100, 1_000_000, 700_000), deadline -> largeA, deadline -> largeB, clock::get)) {
            var report = repair.runOnce();
            assertEquals(3, report.copiedToB());
            assertEquals(List.of(1, 2), largeB.batchSizes);
        }
    }

    @Test
    void entryLimitOrByteLimitStopsBeforeCopying() {
        a.add("one", "kafka", "1");
        a.add("two", "hello", "2");
        try (var repair = service(1, 100_000)) {
            assertReason(RepairException.Reason.INDEX_LIMIT, repair::runOnce);
        }
        try (var repair = service(100, 1)) {
            assertReason(RepairException.Reason.INDEX_LIMIT, repair::runOnce);
        }
        assertTrue(b.records.isEmpty());
    }

    @Test
    void finiteTailRefreshFindsLatePeerAppendAndDoesNotCopyItAgain() {
        a.add("delayed", "kafka", "value");
        a.afterScan = () -> b.add("delayed", "kafka", "value");
        try (var repair = service(100, 100_000)) {
            var report = repair.runOnce();
            assertEquals(0, report.copiedToA() + report.copiedToB());
            assertEquals(1, report.clusterB().partitions().get(0).end());
            assertEquals(1, a.records.size());
            assertEquals(1, b.records.size());
        }
    }

    @Test
    void movingTailDoesNotExtendTheCapturedCopyBoundaryForever() {
        a.add("initial", "kafka", "v");
        a.onCapture = call -> {
            if (call > 3) {
                a.add("tail-" + call, "kafka", "v");
            }
        };
        try (var repair = service(100, 100_000)) {
            var report = repair.runOnce();
            assertEquals(1, report.uniqueEvents());
            assertEquals(1, report.clusterA().partitions().get(0).end());
            assertEquals(1, report.copiedToB());
            assertTrue(a.records.size() > 1);
        }
    }

    @Test
    void regeneratedTargetRebuildsIndexEvenWhenItsOffsetsStartAtZeroAgain() {
        a.add("surviving-copy", "kafka", "value");
        b.add("surviving-copy", "kafka", "value");
        try (var repair = service(100, 100_000)) {
            var before = repair.runOnce();
            b.records.clear();
            b.topicId = "new-topic-id";
            var after = repair.runOnce();
            assertNotEquals(before.clusterB().topicId(), after.clusterB().topicId());
            assertEquals(0, after.clusterB().partitions().get(0).end());
            assertEquals(1, after.copiedToB());
            assertEquals(1, b.records.size());
        }
    }

    @Test
    void topicGenerationChangeDuringIndexingFailsWithoutUsingOldPresenceFlags() {
        a.add("one", "kafka", "value");
        b.onCapture = call -> {
            if (call == 3) {
                b.topicId = "regenerated";
            }
        };
        try (var repair = service(100, 100_000)) {
            assertReason(RepairException.Reason.LOG_CHANGED, repair::runOnce);
            assertTrue(b.records.isEmpty());
        }
    }

    @Test
    void retentionAdvanceAndLeaderEpochChangeAreRejected() {
        var original = a.capture();
        a.beginning = 1;
        assertReason(RepairException.Reason.LOG_CHANGED, () -> original.requireContinuation(a.capture()));
        a.beginning = 0;
        a.epoch++;
        assertReason(RepairException.Reason.LOG_CHANGED, () -> original.requireContinuation(a.capture()));
    }

    @Test
    void sameClusterUnderDifferentAddressesIsRejected() {
        b.clusterId = a.clusterId;
        try (var repair = service(100, 100_000)) {
            assertReason(RepairException.Reason.INVALID_TOPOLOGY, repair::runOnce);
        }
    }

    @Test
    void malformedHeadersAndUnsupportedVersionFailExplicitly() {
        var record = a.add("id", "kafka", "value");
        record.headers().add(RoutedKafkaPublisher.EVENT_ID_HEADER, new byte[] {1});
        try (var repair = service(100, 100_000)) {
            assertReason(RepairException.Reason.INVALID_RECORD, repair::runOnce);
            assertTrue(b.records.isEmpty());
        }
        record.headers().remove(RoutedKafkaPublisher.EVENT_ID_HEADER)
                .add(RoutedKafkaPublisher.EVENT_ID_HEADER, new byte[] {'i', 'd'});
        record.headers().remove(RoutedKafkaPublisher.FORMAT_HEADER)
                .add(RoutedKafkaPublisher.FORMAT_HEADER, new byte[] {2});
        try (var repair = service(100, 100_000)) {
            assertReason(RepairException.Reason.INVALID_RECORD, repair::runOnce);
        }
    }

    @Test
    void deadlineIsCheckedWithinScansAndDoesNotProduceFalseCompletion() {
        a.add("id", "kafka", "value");
        a.beforeScan = () -> clock.set(Duration.ofSeconds(30).toNanos());
        try (var repair = service(100, 100_000)) {
            assertReason(RepairException.Reason.DEADLINE, repair::runOnce);
            assertEquals(null, repair.status().lastCompleted());
            assertEquals(RepairException.Reason.DEADLINE, repair.status().lastFailure().reason());
            assertTrue(b.records.isEmpty());
        }
    }

    @Test
    void partialAckThenFailureIsRecoverableWithoutReplayingTheAcknowledgedCopy() {
        a.add("one", "kafka", "v1");
        a.add("two", "kafka", "v2");
        b.failAppendAt = 2;
        try (var repair = service(100, 100_000)) {
            assertReason(RepairException.Reason.CLIENT_FAILURE, repair::runOnce);
            assertEquals(1, repair.status().lastFailure().copiedToB());
            assertEquals(1, b.records.size());
            b.failAppendAt = -1;
            var recovered = repair.runOnce();
            assertEquals(1, recovered.copiedToB());
            assertEquals(2, b.records.size());
            assertEquals(0, repair.runOnce().copiedToB());
        }
    }

    @Test
    void overlappingRunsAreRejectedAndClosingPreventsNewRuns() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        a.beforeScan = () -> {
            entered.countDown();
            try {
                assertTrue(release.await(3, TimeUnit.SECONDS));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new RepairException(RepairException.Reason.CLOSED, "test owner interrupted");
            }
        };
        var repair = service(100, 100_000);
        try (var caller = Executors.newSingleThreadExecutor()) {
            var running = caller.submit(repair::runOnce);
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertReason(RepairException.Reason.BUSY, repair::runOnce);
            release.countDown();
            running.get(2, TimeUnit.SECONDS);
            repair.close();
            assertReason(RepairException.Reason.CLOSED, repair::runOnce);
        } finally {
            release.countDown();
            repair.close();
        }
    }

    private static void assertReason(RepairException.Reason reason, Runnable operation) {
        assertEquals(reason, assertThrows(RepairException.class, operation::run).reason());
    }

    @Test
    void closeInterruptsAndWaitsForThePeriodicOwnerToReleaseItsResources() throws Exception {
        var entered = new CountDownLatch(1);
        var neverReleased = new CountDownLatch(1);
        a.beforeScan = () -> {
            entered.countDown();
            try {
                neverReleased.await();
            } catch (InterruptedException expected) {
                Thread.currentThread().interrupt();
                throw new RepairException(RepairException.Reason.CLOSED, "periodic owner interrupted");
            }
        };
        var repair = service(100, 100_000);
        try {
            repair.start();
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            repair.close();
            assertFalse(repair.status().running());
            assertEquals(RepairException.Reason.CLOSED, repair.status().lastFailure().reason());
            assertEquals(1, a.closes);
            assertEquals(1, b.closes);
        } finally {
            neverReleased.countDown();
            repair.close();
        }
    }

    @Test
    void fourPartitionRepairCopiesAllMissingPartitionsAndRejectsOddOrMismatchedCounts() {
        FakeLog left = new FakeLog("cluster-a", 4);
        FakeLog right = new FakeLog("cluster-b", 4);
        for (int p = 0; p < 4; p++) {
            String key = keyForPartition(p, 4);
            if (p % 2 == 0) {
                left.add("evt-p" + p, key, "payload-" + p);
            } else {
                right.add("evt-p" + p, key, "payload-" + p);
            }
        }
        var config = RepairConfig.defaults("events");
        try (var repair = new RepairService(config, d -> left, d -> right, System::nanoTime)) {
            var report = repair.runOnce();
            assertEquals(4, report.uniqueEvents());
            assertEquals(2, report.copiedToA());
            assertEquals(2, report.copiedToB());
        }

        FakeLog oddA = new FakeLog("cluster-a", 3);
        FakeLog oddB = new FakeLog("cluster-b", 3);
        try (var repair = new RepairService(config, d -> oddA, d -> oddB, System::nanoTime)) {
            var failure = assertThrows(RepairException.class, repair::runOnce);
            assertEquals(RepairException.Reason.INVALID_TOPOLOGY, failure.reason());
        }

        FakeLog fourA = new FakeLog("cluster-a", 4);
        FakeLog twoB = new FakeLog("cluster-b", 2);
        try (var repair = new RepairService(config, d -> fourA, d -> twoB, System::nanoTime)) {
            var failure = assertThrows(RepairException.class, repair::runOnce);
            assertEquals(RepairException.Reason.INVALID_TOPOLOGY, failure.reason());
        }
    }

    @Test
    void metricsListenerObservesRepairSuccessAndFailureWithoutCorruptingResult() {
        var events = new ArrayList<String>();
        io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener throwing =
                new io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener() {
                    @Override public void onRepairCompleted(String topic, RepairReport report, Duration duration) {
                        events.add("completed:" + topic + ":" + report.copiedToB());
                        throw new RuntimeException("metrics boom");
                    }
                    @Override public void onRepairFailed(String topic, RepairException.Reason reason,
                                                         String message, Duration duration) {
                        events.add("failed:" + topic + ":" + reason);
                        throw new RuntimeException("metrics boom");
                    }
                };
        var config = RepairConfig.defaults("events");
        FakeLog left = new FakeLog("cluster-a");
        FakeLog right = new FakeLog("cluster-b");
        left.add("evt-1", "kafka", "payload");
        try (var repair = new RepairService(config, d -> left, d -> right, System::nanoTime, throwing)) {
            var report = repair.runOnce();
            assertEquals(1, report.copiedToB());
        }
        FakeLog badA = new FakeLog("same-cluster");
        FakeLog badB = new FakeLog("same-cluster");
        try (var repair = new RepairService(config, d -> badA, d -> badB, System::nanoTime, throwing)) {
            var error = assertThrows(RepairException.class, repair::runOnce);
            assertEquals(RepairException.Reason.INVALID_TOPOLOGY, error.reason());
        }
        assertEquals(List.of("completed:events:1", "failed:events:INVALID_TOPOLOGY"), events);
    }

    @Test
    void finiteRetentionIncrementalRepairAdvancesWatermarksAllowsDeletedPrefixAndAvoidsPingPong() {
        var finiteConfig = RepairConfig.defaults("events").withRetentionMode(RetentionMode.FINITE_WINDOW);
        FakeLog left = new FakeLog("cluster-a");
        FakeLog right = new FakeLog("cluster-b");
        left.addRaw("evt-a1", "kafka", "payload-a1");
        right.addRaw("evt-b1", "hello", "payload-b1");

        try (var repair = new RepairService(finiteConfig, d -> left, d -> right, System::nanoTime)) {
            var r1 = repair.runOnce();
            assertEquals(1, r1.copiedToA());
            assertEquals(1, r1.copiedToB());
            assertEquals(2, left.watermarks.size());
            assertEquals(2, right.watermarks.size());

            // Run 2 sees the REPLICA copies written in Run 1: must NOT ping-pong them back and advances watermarks to (1, 1).
            var r2 = repair.runOnce();
            assertEquals(0, r2.copiedToA());
            assertEquals(0, r2.copiedToB());

            // Simulate retention deleting converged prefix [0, 1) on both sides (beginning=1 <= W=1).
            left.beginning = 1;
            right.beginning = 1;
            left.addRaw("evt-a2", "kafka", "payload-a2");

            var r3 = repair.runOnce();
            assertEquals(1, r3.uniqueEvents());
            assertEquals(0, r3.copiedToA());
            assertEquals(1, r3.copiedToB());

            var r4 = repair.runOnce();
            assertEquals(0, r4.copiedToA());
            assertEquals(0, r4.copiedToB());
        }
    }

    @Test
    void finiteRetentionFailsClosedOnUnverifiedPrefixDeletionAndResetsOnTopicRecreation() {
        var finiteConfig = RepairConfig.defaults("events").withRetentionMode(RetentionMode.FINITE_WINDOW);
        FakeLog left = new FakeLog("cluster-a");
        FakeLog right = new FakeLog("cluster-b");
        left.addRaw("evt-1", "kafka", "p1");

        try (var repair = new RepairService(finiteConfig, d -> left, d -> right, System::nanoTime)) {
            repair.runOnce();
            repair.runOnce();
            left.addRaw("evt-2", "kafka", "p2");
            left.beginning = 2;
            var failure = assertThrows(RepairException.class, repair::runOnce);
            assertEquals(RepairException.Reason.LOG_CHANGED, failure.reason());
        }

        // Partial watermark (only left persisted, right absent) conservatively treats start as 0.
        FakeLog aLog = new FakeLog("cluster-a");
        FakeLog bLog = new FakeLog("cluster-b");
        aLog.addRaw("evt-1", "kafka", "p1");
        try (var repair = new RepairService(finiteConfig, d -> aLog, d -> bLog, System::nanoTime)) {
            repair.runOnce();
            repair.runOnce();
            bLog.watermarks.clear();
            aLog.beginning = 1;
            var failure = assertThrows(RepairException.class, repair::runOnce);
            assertEquals(RepairException.Reason.LOG_CHANGED, failure.reason());
        }

        var bA = aLog.capture();
        var bB = bLog.capture();
        var wmAB = RepairWatermark.of(bA, bB, 0, 1234L);
        var wmBA = RepairWatermark.of(bB, bA, 0, 1234L);
        assertArrayEquals(wmAB.record("wm").key(), wmBA.record("wm").key());
        var rec = wmAB.record("wm");
        var decoded = RepairWatermark.decodeIfMatching(
                new ConsumerRecord<>(rec.topic(), rec.partition(), 0, rec.key(), rec.value()), bB, bA, 2);
        assertEquals(wmAB, decoded);
        assertThrows(RepairException.class, () -> RepairWatermark.decodeIfMatching(
                new ConsumerRecord<>(rec.topic(), rec.partition(), 0, rec.key(), null), bA, bB, 2));
    }

    private static String keyForPartition(int target, int count) {
        for (int i = 0; i < 200; i++) {
            String candidate = "k-" + i;
            if (new Event("id", candidate, new byte[0]).partition(count) == target) {
                return candidate;
            }
        }
        throw new AssertionError("no key for partition " + target);
    }

    private static final class FakeLog implements RepairLog {
        private final List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        private final List<Integer> batchSizes = new ArrayList<>();
        private final Map<Integer, RepairWatermark> watermarks = new java.util.HashMap<>();
        private final int partitionCount;
        private String clusterId;
        private String topicId;
        private int captures;
        private int scans;
        private int closes;
        private int appends;
        private long beginning;
        private int epoch = 1;
        private int failAppendAt = -1;
        private Runnable beforeScan = () -> {};
        private Runnable afterScan = () -> {};
        private IntConsumer onCapture = ignored -> {};

        private FakeLog(String name) {
            this(name, 2);
        }

        private FakeLog(String name, int partitionCount) {
            this.partitionCount = partitionCount;
            clusterId = name;
            topicId = name + "-topic";
        }

        private ConsumerRecord<byte[], byte[]> add(String id, String key, String payload) {
            return addBytes(id, key, payload.getBytes(StandardCharsets.UTF_8));
        }

        private ConsumerRecord<byte[], byte[]> addBytes(String id, String key, byte[] payload) {
            int partition = partitionCount >= 2 && partitionCount % 2 == 0
                    ? new Event(id, key, new byte[0]).partition(partitionCount)
                    : 0;
            long offset = records.stream().filter(record -> record.partition() == partition).count();
            var record = new ConsumerRecord<>("events", partition, offset,
                    key.getBytes(StandardCharsets.UTF_8), payload);
            record.headers().add(RoutedKafkaPublisher.EVENT_ID_HEADER, id.getBytes(StandardCharsets.UTF_8));
            record.headers().add(RoutedKafkaPublisher.FORMAT_HEADER, new byte[] {1});
            records.add(record);
            return record;
        }

        @Override
        public RepairReport.LogBoundary capture() {
            onCapture.accept(++captures);
            var map = new java.util.HashMap<Integer, RepairReport.PartitionBoundary>(partitionCount);
            for (int p = 0; p < partitionCount; p++) {
                int partition = p;
                map.put(partition, new RepairReport.PartitionBoundary(beginning,
                        records.stream().filter(r -> r.partition() == partition).count(), epoch));
            }
            return new RepairReport.LogBoundary(clusterId, topicId, map);
        }

        @Override
        public void scan(RepairReport.LogBoundary boundary, Map<Integer, Long> from,
                          Consumer<ConsumerRecord<byte[], byte[]>> visitor) {
            scans++;
            Runnable before = beforeScan;
            beforeScan = () -> {};
            before.run();
            for (var record : List.copyOf(records)) {
                if (record.offset() >= from.get(record.partition())
                        && record.offset() < boundary.partitions().get(record.partition()).end()) {
                    visitor.accept(record);
                }
            }
            Runnable after = afterScan;
            afterScan = () -> {};
            after.run();
        }

        @Override
        public void appendBatch(List<ConsumerRecord<byte[], byte[]>> batch,
                                Consumer<ConsumerRecord<byte[], byte[]>> onAcked) {
            batchSizes.add(batch.size());
            RepairLog.super.appendBatch(batch, onAcked);
        }

        private ConsumerRecord<byte[], byte[]> addRaw(String id, String key, String payload) {
            int partition = new Event(id, key, new byte[0]).partition(partitionCount);
            long offset = records.stream().filter(record -> record.partition() == partition).count();
            var raw = EventCodec.raw("events", new Event(id, key, payload.getBytes(StandardCharsets.UTF_8)),
                    java.util.UUID.randomUUID(), partitionCount);
            var record = new ConsumerRecord<>("events", partition, offset, raw.key(), raw.value());
            raw.headers().forEach(record.headers()::add);
            records.add(record);
            return record;
        }

        private ConsumerRecord<byte[], byte[]> addReplica(ConsumerRecord<byte[], byte[]> source) {
            var replica = EventCodec.replica("events", source, 900_000, partitionCount);
            long offset = records.stream().filter(record -> record.partition() == replica.partition()).count();
            var record = new ConsumerRecord<>("events", replica.partition(), offset, replica.key(), replica.value());
            replica.headers().forEach(record.headers()::add);
            records.add(record);
            return record;
        }

        @Override
        public Map<Integer, RepairWatermark> readWatermarks(RepairReport.LogBoundary local,
                                                            RepairReport.LogBoundary peer) {
            var matched = new java.util.HashMap<Integer, RepairWatermark>();
            for (var wm : watermarks.values()) {
                var rec = wm.record("wm");
                var decoded = RepairWatermark.decodeIfMatching(
                        new ConsumerRecord<>(rec.topic(), rec.partition(), 0, rec.key(), rec.value()),
                        local, peer, partitionCount);
                if (decoded != null) {
                    matched.put(decoded.partition(), decoded);
                }
            }
            return matched;
        }

        @Override
        public void writeWatermarks(List<RepairWatermark> next) {
            for (var wm : next) {
                watermarks.put(wm.partition(), wm);
            }
        }

        @Override
        public void append(ConsumerRecord<byte[], byte[]> record) {
            if (++appends == failAppendAt) {
                throw new IllegalStateException("injected append failure");
            }
            addReplica(record);
        }

        @Override
        public void close() { closes++; }
    }
}
