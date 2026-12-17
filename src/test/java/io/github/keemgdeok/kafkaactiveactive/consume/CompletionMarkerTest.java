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
        assertEquals("completion ID/key/payload conflict", mismatch.getMessage());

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
}
