package io.github.keemgdeok.kafkaactiveactive.consume;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;

import java.time.Duration;
import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class CompletionMarkerTest {
    @Test void versionedCompletionRoundTripsWithoutDependingOnInputOffsetNumbers() {
        var original = CompletionMarker.event(DeliveryWindowTest.record("id-한글", "hello", 190,
                new byte[] {0, -1, 1}), 1_024);
        var encoded = original.record("ledger");
        var decoded = CompletionMarker.decode(new ConsumerRecord<>("ledger", 1, 7, encoded.key(), encoded.value()), 1_024);
        assertEquals(original.id(), decoded.id());
        assertTrue(original.matches(decoded));
        decoded.hash()[0]++;
        assertTrue(original.matches(decoded));
    }

    @Test void tombstonesAndUnsupportedVersionsCannotEraseCompletionHistorySilently() {
        assertThrows(IllegalStateException.class, () -> CompletionMarker.decode(
                new ConsumerRecord<>("ledger", 0, 0, new byte[] {'i'}, null), 1_024));
        byte[] invalid = new byte[37];
        invalid[0] = 2;
        assertThrows(IllegalStateException.class, () -> CompletionMarker.decode(
                new ConsumerRecord<>("ledger", 0, 0, new byte[] {'i'}, invalid), 1_024));
    }

    @Test void byteBudgetIsCheckedBeforeAddingOrReservingACompletion() {
        var settings = new ConsumerSettings("events", "group", Duration.ofSeconds(1), 10, 100, 1, 1_024);
        var index = new CompletedIndex(settings);
        var marker = CompletionMarker.event(DeliveryWindowTest.record("one", "kafka", 0, new byte[] {1}), 1_024);
        assertThrows(IllegalStateException.class, () -> index.reserve(List.of(marker)));
        assertThrows(IllegalStateException.class, () -> index.add(marker));
        assertEquals(0, index.size());
    }

    @Test void namespacesAreStableAndIsolateTopicGroupAndPartition() {
        var a = ConsumerSettings.defaults("events", "a");
        assertEquals(a.completionTopic(), ConsumerSettings.defaults("events", "a").completionTopic());
        assertNotEquals(a.completionTopic(), ConsumerSettings.defaults("events", "b").completionTopic());
        assertNotEquals(a.completionTopic(), ConsumerSettings.defaults("other", "a").completionTopic());
        assertNotEquals(a.transactionalId(0), a.transactionalId(1));
        assertNotEquals(a.transactionalId(1), a.transactionalId(2));
        assertNotEquals(a.transactionalId(2), a.transactionalId(3));
        assertNotNull(a.transactionalId(255));
        assertThrows(IllegalArgumentException.class, () -> a.transactionalId(-1));
        assertThrows(IllegalArgumentException.class, () -> a.transactionalId(256));
    }

    @Test void completionMarkerRoundTripsForEvenPartitionCountsAndRejectsOutOfRange() {
        var event = new io.github.keemgdeok.kafkaactiveactive.publish.Event("evt-p3", "k-p3", new byte[] {7, 8});
        String keyForP3 = null;
        for (int i = 0; i < 100; i++) {
            String candidate = "key-" + i;
            if (new io.github.keemgdeok.kafkaactiveactive.publish.Event("id", candidate, new byte[0]).partition(4) == 3) {
                keyForP3 = candidate;
                break;
            }
        }
        assertNotNull(keyForP3);
        var record = new ConsumerRecord<>("events", 3, 0,
                keyForP3.getBytes(StandardCharsets.UTF_8), event.payload());
        record.headers().add(io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.EVENT_ID_HEADER,
                "evt-p3".getBytes(StandardCharsets.UTF_8));
        record.headers().add(io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.FORMAT_HEADER, new byte[] {1});
        var marker = CompletionMarker.event(record, 1_024, 4);
        assertEquals(3, marker.partition());
        var encoded = marker.record("completed");
        var decoded = CompletionMarker.decode(new ConsumerRecord<>(encoded.topic(), encoded.partition(), 0,
                encoded.key(), encoded.value()), 1_024, 4);
        assertEquals(3, decoded.partition());
        assertTrue(marker.matches(decoded));
        assertThrows(IllegalStateException.class, () -> CompletionMarker.decode(
                new ConsumerRecord<>(encoded.topic(), encoded.partition(), 0, encoded.key(), encoded.value()), 1_024, 2));
    }

    @Test void replayTimeoutAndLedgerPollBatchSizeAreDecoupledFromOperationTimeout() {
        var defaults = ConsumerSettings.defaults("events", "group");
        assertEquals(ConsumerSettings.DEFAULT_REPLAY_TIMEOUT, defaults.replayTimeout());

        var sevenArg = new ConsumerSettings("events", "group", Duration.ofSeconds(2), 10, 100, 1_000_000, 1_024);
        assertEquals(ConsumerSettings.DEFAULT_REPLAY_TIMEOUT, sevenArg.replayTimeout());

        var custom = new ConsumerSettings("events", "group", Duration.ofSeconds(1), 10, 100, 1_000_000, 1_024,
                Duration.ofMinutes(5));
        assertEquals(Duration.ofMinutes(5), custom.replayTimeout());
        var tiny = new ConsumerSettings("events", "group", Duration.ofSeconds(5), 10, 100, 1_000_000, 1_024,
                Duration.ofMillis(1));
        assertEquals(Duration.ofMillis(1), tiny.replayTimeout());

        assertThrows(NullPointerException.class, () -> new ConsumerSettings("events", "group",
                Duration.ofSeconds(1), 10, 100, 1_000_000, 1_024, null));
        assertThrows(IllegalArgumentException.class, () -> new ConsumerSettings("events", "group",
                Duration.ofSeconds(1), 10, 100, 1_000_000, 1_024, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new ConsumerSettings("events", "group",
                Duration.ofSeconds(1), 10, 100, 1_000_000, 1_024, Duration.ofMinutes(5).plusMillis(1)));

        var nativeProps = java.util.Map.<String, Object>of("bootstrap.servers", "localhost:19092");
        assertEquals(10, CompletionLedger.readerProperties(custom, nativeProps).get("max.poll.records"));
        assertEquals(CompletionLedger.REPLAY_MAX_POLL_RECORDS,
                CompletionLedger.ledgerReaderProperties(custom, nativeProps).get("max.poll.records"));

        assertEquals(Duration.ofNanos(1), CompletionLedger.replayRemaining(100L, () -> 99L));
        var expired = assertThrows(IllegalStateException.class,
                () -> CompletionLedger.replayRemaining(100L, () -> 100L));
        assertTrue(expired.getMessage().contains("completion replay deadline elapsed"));
        assertTrue(expired.getCause() instanceof java.util.concurrent.TimeoutException);
    }

    @Test void mergedCompletionIndexTracksPresenceDetectsConflictsAndEnforcesBounds() {
        var settings = new ConsumerSettings("events", "group", Duration.ofSeconds(1), 10, 3, 10_000, 1_024);
        var merged = new CompletionReplicator.MergedIndex(settings);
        var onlyA = CompletionMarker.event(DeliveryWindowTest.record("only-a", "kafka", 0, new byte[] {1}), 1_024);
        var onlyB = CompletionMarker.event(DeliveryWindowTest.record("only-b", "hello", 0, new byte[] {2}), 1_024);
        var both = CompletionMarker.event(DeliveryWindowTest.record("both", "kafka", 1, new byte[] {3}), 1_024);
        var conflict = CompletionMarker.event(DeliveryWindowTest.record("both", "kafka", 1, new byte[] {9}), 1_024);

        merged.add(onlyA, 0);
        merged.add(both, 0);
        merged.add(both, 1);
        merged.add(onlyB, 1);

        assertEquals(3, merged.size());
        assertEquals(List.of(onlyB), merged.missingOn(0));
        assertEquals(List.of(onlyA), merged.missingOn(1));

        var mismatch = assertThrows(IllegalStateException.class, () -> merged.add(conflict, 1));
        assertEquals("completed event ID has a different key or payload: id=both, partition=0", mismatch.getMessage());

        var overflow = CompletionMarker.event(DeliveryWindowTest.record("fourth", "hello", 1, new byte[] {4}), 1_024);
        var capped = assertThrows(IllegalStateException.class, () -> merged.add(overflow, 0));
        assertEquals("completion index limit exceeded", capped.getMessage());
    }

    @Test void unifiedKafkaClientPropertiesEnforceSafetyAndRejectBlankOrDuplicateBootstraps() {
        var weakened = java.util.Map.<String, Object>of(
                "bootstrap.servers", "localhost:19092",
                "acks", "0",
                "enable.idempotence", false,
                "retries", 0,
                "max.in.flight.requests.per.connection", 6);
        var effective = io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.writer(
                weakened, Duration.ofSeconds(5), 1_024);
        assertEquals("all", effective.get("acks"));
        assertEquals(true, effective.get("enable.idempotence"));
        assertEquals(Integer.MAX_VALUE, effective.get("retries"));
        assertEquals(5, effective.get("max.in.flight.requests.per.connection"));

        var nullBootstrap = new java.util.HashMap<String, Object>();
        nullBootstrap.put("bootstrap.servers", null);
        var validA = java.util.Map.<String, Object>of("bootstrap.servers", "localhost:19092");
        var validB = java.util.Map.<String, Object>of("bootstrap.servers", "localhost:29092");
        var blockedB = java.util.Map.<String, Object>of(
                "bootstrap.servers", "localhost:29092", "partitioner.class", "custom");
        assertThrows(IllegalArgumentException.class,
                () -> io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.requireIndependentBootstraps(nullBootstrap, validB));
        assertThrows(IllegalArgumentException.class,
                () -> io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.requireIndependentBootstraps(
                        java.util.Map.of("bootstrap.servers", "   "), validB));
        assertThrows(IllegalArgumentException.class,
                () -> io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.requireIndependentBootstraps(validB, validB));
        assertThrows(IllegalArgumentException.class,
                () -> io.github.keemgdeok.kafkaactiveactive.publish.RoutedKafkaPublisher.open(
                        io.github.keemgdeok.kafkaactiveactive.publish.PublishConfig.defaults("events"), nullBootstrap, validB));
        assertThrows(IllegalArgumentException.class,
                () -> new ActiveKafkaConsumer(ConsumerSettings.defaults("events", "g"), nullBootstrap, validB));
        assertThrows(IllegalArgumentException.class,
                () -> new ActiveKafkaConsumer(ConsumerSettings.defaults("events", "g"), validA, blockedB));
        assertThrows(IllegalArgumentException.class,
                () -> new CompletionReplicator(ConsumerSettings.defaults("events", "g"), validB, validB));
        assertThrows(IllegalArgumentException.class,
                () -> new CompletionReplicator(ConsumerSettings.defaults("events", "g"), validA, blockedB));
        assertThrows(IllegalArgumentException.class,
                () -> new GroupTransition(ConsumerSettings.defaults("events", "g"), nullBootstrap, validB, () -> true));
        assertThrows(IllegalArgumentException.class,
                () -> new GroupTransition(ConsumerSettings.defaults("events", "g"), validB, validB, () -> true));
        assertThrows(IllegalArgumentException.class,
                () -> new GroupTransition(ConsumerSettings.defaults("events", "g"), validA, blockedB, () -> true));
        assertThrows(IllegalArgumentException.class,
                () -> new io.github.keemgdeok.kafkaactiveactive.repair.RepairService(
                        io.github.keemgdeok.kafkaactiveactive.repair.RepairConfig.defaults("events"),
                        java.util.Map.of("bootstrap.servers", "localhost:19092", "partitioner.class", "custom"), validB));
    }

    @Test void v2CompletionMarkersRoundTripCoexistWithV1AndSupportTombstonesOnlyWhenEnabled() {
        var v1 = CompletionMarker.event(DeliveryWindowTest.record("evt-upgrade", "hello", 190,
                new byte[] {0, -1, 1}), 1_024);
        assertEquals(CompletionMarker.NO_TIMESTAMP, v1.completedAtMillis());
        assertEquals(CompletionMarker.V1_BYTES, v1.record("ledger").value().length);

        long ts = 1_700_000_000_123L;
        var v2 = v1.withCompletedAt(ts);
        var encodedV2 = v2.record("ledger");
        assertEquals(CompletionMarker.V2_BYTES, encodedV2.value().length);
        var decodedV2 = CompletionMarker.decode(
                new ConsumerRecord<>("ledger", v2.partition(), 3, encodedV2.key(), encodedV2.value()), 1_024);
        assertEquals(ts, decodedV2.completedAtMillis());
        assertTrue(v1.matches(decodedV2));
        assertTrue(decodedV2.matches(v1));
        assertTrue(decodedV2.isExpired(ts + 1));
        assertTrue(!decodedV2.isExpired(ts));
        assertTrue(!v1.isExpired(Long.MAX_VALUE));

        // Reject unsupported version 3 and negative v2 timestamp.
        byte[] v3 = new byte[45];
        v3[0] = 3;
        assertThrows(IllegalStateException.class, () -> CompletionMarker.decode(
                new ConsumerRecord<>("ledger", 0, 0, "id".getBytes(StandardCharsets.UTF_8), v3), 1_024));
        byte[] negativeTs = java.nio.ByteBuffer.allocate(45).put((byte) 2).putInt(0).putLong(-5L).put(new byte[32]).array();
        assertThrows(IllegalStateException.class, () -> CompletionMarker.decode(
                new ConsumerRecord<>("ledger", 0, 0, "id".getBytes(StandardCharsets.UTF_8), negativeTs), 1_024));

        // Tombstones fail closed by default and decode cleanly only when allowTombstones is true.
        var tombstone = v2.tombstoneRecord("ledger");
        var tombstoneRecord = new ConsumerRecord<>("ledger", tombstone.partition(), 9, tombstone.key(), tombstone.value());
        assertThrows(IllegalStateException.class, () -> CompletionMarker.decodeEntry(tombstoneRecord, 1_024, 2, false));
        var decodedTombstone = CompletionMarker.decodeEntry(tombstoneRecord, 1_024, 2, true);
        assertTrue(decodedTombstone.isTombstone());
        assertEquals("evt-upgrade", decodedTombstone.id());
        // Empty non-null byte array is still corrupt even when tombstones are allowed.
        assertThrows(IllegalStateException.class, () -> CompletionMarker.decodeEntry(
                new ConsumerRecord<>("ledger", 0, 9, "evt-upgrade".getBytes(StandardCharsets.UTF_8), new byte[0]),
                1_024, 2, true));
    }

    @Test void completedIndexAndMergedIndexReclaimTombstonedBudgetAndExpireOnlyV2Markers() {
        var finite = new ConsumerSettings("events", "group", Duration.ofSeconds(1), 10, 1, 220, 1_024)
                .withDedupWindow(Duration.ofMinutes(10), Duration.ZERO);
        assertEquals(io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode.FINITE_WINDOW,
                finite.retentionMode());
        assertEquals(io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode.INFINITE,
                ConsumerSettings.defaults("events", "group").retentionMode());
        assertThrows(IllegalArgumentException.class,
                () -> ConsumerSettings.defaults("events", "group").withDedupWindow(Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> ConsumerSettings.defaults("events", "group").withDedupWindow(Duration.ofSeconds(1), Duration.ofSeconds(-1)));

        var index = new CompletedIndex(finite);
        var first = CompletionMarker.event(DeliveryWindowTest.record("e1", "kafka", 0, new byte[] {1}), 1_024)
                .withCompletedAt(1_000L);
        var second = CompletionMarker.event(DeliveryWindowTest.record("e2", "kafka", 1, new byte[] {2}), 1_024)
                .withCompletedAt(2_000L);
        index.add(first);
        assertEquals(1, index.size());
        assertThrows(IllegalStateException.class, () -> index.add(second));
        // Tombstone reclaims entry count and byte budget so second fits.
        index.apply(new CompletionMarker.Decoded("e1", first.partition(), null));
        assertEquals(0, index.size());
        assertEquals(0L, index.bytes());
        index.add(second);
        assertEquals(1, index.size());

        // MergedIndex expiry + tombstone collapse + ID reuse without false conflict.
        var mergedSettings = ConsumerSettings.defaults("events", "group")
                .withDedupWindow(Duration.ofSeconds(10), Duration.ZERO);
        var merged = new CompletionReplicator.MergedIndex(mergedSettings);
        var v1Old = CompletionMarker.event(DeliveryWindowTest.record("v1-id", "kafka", 0, new byte[] {1}), 1_024);
        var expiredOnBoth = CompletionMarker.event(DeliveryWindowTest.record("exp-both", "kafka", 1, new byte[] {2}), 1_024)
                .withCompletedAt(1_000L);
        var expiredOnlyB = CompletionMarker.event(DeliveryWindowTest.record("exp-b", "hello", 0, new byte[] {3}), 1_024)
                .withCompletedAt(1_000L);
        var freshOnlyA = CompletionMarker.event(DeliveryWindowTest.record("fresh-a", "hello", 1, new byte[] {4}), 1_024)
                .withCompletedAt(9_500L);
        var reusedOld = CompletionMarker.event(DeliveryWindowTest.record("reused", "kafka", 2, new byte[] {5}), 1_024)
                .withCompletedAt(1_000L);
        var reusedNew = CompletionMarker.event(DeliveryWindowTest.record("reused", "kafka", 2, new byte[] {99}), 1_024)
                .withCompletedAt(9_800L);

        // Side 0 replay: v1Old, expiredOnBoth, expiredOnlyB + tombstone, freshOnlyA, reusedOld + tombstone + reusedNew.
        merged.add(v1Old, 0);
        merged.add(expiredOnBoth, 0);
        merged.add(expiredOnlyB, 0);
        merged.apply(new CompletionMarker.Decoded("exp-b", expiredOnlyB.partition(), null), 0);
        merged.add(freshOnlyA, 0);
        merged.add(reusedOld, 0);
        merged.apply(new CompletionMarker.Decoded("reused", reusedOld.partition(), null), 0);
        merged.add(reusedNew, 0);

        // Side 1 replay: expiredOnBoth, expiredOnlyB (still live), reusedOld + tombstone.
        merged.add(expiredOnBoth, 1);
        merged.add(expiredOnlyB, 1);
        merged.add(reusedOld, 1);
        merged.apply(new CompletionMarker.Decoded("reused", reusedOld.partition(), null), 1);

        merged.verifyCrossClusterConsistency();

        long cutoff = 5_000L;
        assertEquals(3, merged.liveCount(cutoff)); // v1Old, freshOnlyA, reusedNew
        assertEquals(List.of(), merged.missingOn(0, cutoff)); // expiredOnlyB must NOT be copied back to A
        var missingOnB = merged.missingOn(1, cutoff);
        assertEquals(3, missingOnB.size()); // v1Old, freshOnlyA, reusedNew
        assertEquals(List.of(expiredOnBoth), merged.expiredOn(0, cutoff));
        assertEquals(2, merged.expiredOn(1, cutoff).size()); // expiredOnBoth + expiredOnlyB

        // Live conflicting final state across clusters still fails closed in verifyCrossClusterConsistency.
        var conflicting = new CompletionReplicator.MergedIndex(mergedSettings);
        conflicting.add(reusedNew, 0);
        conflicting.add(reusedOld, 1);
        assertThrows(IllegalStateException.class, conflicting::verifyCrossClusterConsistency);
    }

    @Test void computeResumeOffsetsPreservesZeroForInfiniteAndBoundsFiniteRetentionPartitions() {
        var boundary = new io.github.keemgdeok.kafkaactiveactive.repair.RepairReport.LogBoundary(
                "cluster-b", "topic-b", java.util.Map.of(
                        0, new io.github.keemgdeok.kafkaactiveactive.repair.RepairReport.PartitionBoundary(10L, 25L, 1),
                        1, new io.github.keemgdeok.kafkaactiveactive.repair.RepairReport.PartitionBoundary(20L, 40L, 1),
                        2, new io.github.keemgdeok.kafkaactiveactive.repair.RepairReport.PartitionBoundary(5L, 15L, 1),
                        3, new io.github.keemgdeok.kafkaactiveactive.repair.RepairReport.PartitionBoundary(0L, 10L, 1)));
        String expectedMeta = "kaa-ledger=ledger-b;input=topic-b";

        // Default infinite mode always resets all partitions to 0.
        assertEquals(java.util.Map.of(0, 0L, 1, 0L, 2, 0L, 3, 0L),
                CompletionLedger.computeResumeOffsets(4, false, expectedMeta, boundary, java.util.Map.of()));

        // Finite mode with no prior committed offsets starts at each partition's retained beginning.
        assertEquals(java.util.Map.of(0, 10L, 1, 20L, 2, 5L, 3, 0L),
                CompletionLedger.computeResumeOffsets(4, true, expectedMeta, boundary, java.util.Map.of()));

        // Finite mode uses max(beginning, committed) when metadata matches, ignores stale metadata.
        var existing = java.util.Map.of(
                0, new org.apache.kafka.clients.consumer.OffsetAndMetadata(18L, expectedMeta),
                1, new org.apache.kafka.clients.consumer.OffsetAndMetadata(12L, expectedMeta),
                2, new org.apache.kafka.clients.consumer.OffsetAndMetadata(14L, "kaa-ledger=old;input=topic-b"),
                3, new org.apache.kafka.clients.consumer.OffsetAndMetadata(10L, expectedMeta));
        assertEquals(java.util.Map.of(0, 18L, 1, 20L, 2, 5L, 3, 10L),
                CompletionLedger.computeResumeOffsets(4, true, expectedMeta, boundary, existing));

        // Matching committed offset past log end fails closed.
        var pastEnd = java.util.Map.of(
                0, new org.apache.kafka.clients.consumer.OffsetAndMetadata(26L, expectedMeta));
        assertThrows(IllegalStateException.class,
                () -> CompletionLedger.computeResumeOffsets(4, true, expectedMeta, boundary, pastEnd));
    }
}
