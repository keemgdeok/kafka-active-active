package io.github.keemgdeok.kafkaactiveactive.consume;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

class DeliveryWindowTest {
    private final ConsumerSettings settings = ConsumerSettings.defaults("events", "group");

    @Test void duplicateIdsInOnePollAreDeliveredOnceAndAllTheirOffsetsAdvanceTogether() {
        var first = record("one", "kafka", 0, new byte[] {1});
        var duplicate = record("one", "kafka", 1, new byte[] {1});
        var window = new DeliveryWindow(List.of(first, duplicate), Map.of(0, at(2, 7)), new CompletedIndex(settings), 1_024);
        assertEquals(1, window.batch().records().size());
        var plan = window.plan(window.batch().processed());
        assertEquals(2, plan.next().get(0).offset());
        assertEquals(1, plan.markers().get(0).size());
    }

    @Test void partialPrefixNeverCommitsPastUnfinishedRecordEvenWithCompletedRecordsAfterIt() {
        var index = new CompletedIndex(settings);
        var one = record("one", "kafka", 0, new byte[] {1});
        var two = record("two", "kafka", 1, new byte[] {2});
        var three = record("three", "kafka", 2, new byte[] {3});
        index.add(CompletionMarker.event(three, 1_024));
        var window = new DeliveryWindow(List.of(one, two, three), Map.of(0, at(3, 7)), index, 1_024);
        assertEquals(2, window.batch().records().size());
        var plan = window.plan(window.batch().processedPrefix(1));
        assertEquals(1, plan.next().get(0).offset());
        assertEquals(1, plan.rewind().get(0).offset());
        assertEquals("one", plan.markers().get(0).getFirst().id());
    }

    @Test void eachPartitionAdvancesIndependentlyWithoutSkippingAHole() {
        var a = record("a", "kafka", 0, new byte[] {1});
        var b = record("b", "hello", 0, new byte[] {2});
        var window = new DeliveryWindow(List.of(a, b), Map.of(0, at(1, 7), 1, at(1, 7)), new CompletedIndex(settings), 1_024);
        var plan = window.plan(window.batch().processedPrefix(1));
        assertEquals(1, plan.next().get(0).offset());
        assertEquals(0, plan.next().get(1).offset());
        assertFalse(plan.rewind().containsKey(0));
        assertEquals(0, plan.rewind().get(1).offset());
    }

    @Test void conflictingPayloadIsRejectedBeforeDeliveryAndCompletedMarkerCannotHideIt() {
        var first = record("same", "kafka", 0, new byte[] {1});
        var second = record("same", "kafka", 1, new byte[] {2});
        var inBatch = assertThrows(IllegalStateException.class, () -> new DeliveryWindow(List.of(first, second),
                Map.of(0, at(2, 7)), new CompletedIndex(settings), 1_024));
        assertEquals("event ID reused with a different key or payload: id=same, partition=0, offset=1", inBatch.getMessage());
        var index = new CompletedIndex(settings);
        index.add(CompletionMarker.event(first, 1_024));
        var afterCompletion = assertThrows(IllegalStateException.class,
                () -> new DeliveryWindow(List.of(second), Map.of(0, at(2, 7)), index, 1_024));
        assertEquals(inBatch.getMessage(), afterCompletion.getMessage());
    }

    @Test void completedIndexNeverEvictsAndReservesCapacityBeforeTransaction() {
        var limits = new ConsumerSettings("events", "group", java.time.Duration.ofSeconds(1), 10, 1, 1_024, 1_024);
        var index = new CompletedIndex(limits);
        var one = CompletionMarker.event(record("one", "kafka", 0, new byte[] {1}), 1_024);
        var two = CompletionMarker.event(record("two", "kafka", 1, new byte[] {2}), 1_024);
        index.add(one);
        assertThrows(IllegalStateException.class, () -> index.reserve(List.of(two)));
        assertTrue(index.contains(one));
        assertEquals(1, index.size());
    }

    @Test void staleBatchTokenAndInvalidPrefixAreRejected() {
        var record = record("one", "kafka", 0, new byte[] {1});
        var a = new DeliveryWindow(List.of(record), Map.of(0, at(1, 7)), new CompletedIndex(settings), 1_024);
        var b = new DeliveryWindow(List.of(record), Map.of(0, at(1, 7)), new CompletedIndex(settings), 1_024);
        assertThrows(IllegalArgumentException.class, () -> a.plan(b.batch().processed()));
        assertThrows(IllegalArgumentException.class, () -> a.batch().processedPrefix(2));
    }

    @Test void committedAndRewoundOffsetsKeepTheLeaderEpochThatDetectsLostEvents() {
        var one = record("one", "kafka", 0, new byte[] {1});
        var two = record("two", "kafka", 1, new byte[] {2});
        var window = new DeliveryWindow(List.of(one, two), Map.of(0, at(2, 7)), new CompletedIndex(settings), 1_024);
        assertEquals(at(2, 7), window.plan(window.batch().processed()).next().get(0));
        var partial = window.plan(window.batch().processedPrefix(1));
        assertEquals(at(1, 5), partial.next().get(0));
        assertEquals(at(1, 5), partial.rewind().get(0));
        assertEquals(at(0, 5), window.beginnings().get(0));
    }

    private static OffsetAndMetadata at(long offset, int epoch) {
        return new OffsetAndMetadata(offset, Optional.of(epoch), "");
    }

    static ConsumerRecord<byte[], byte[]> record(String id, String key, long offset, byte[] payload) {
        var encoded = EventCodec.encode("events", new Event(id, key, payload));
        var record = new ConsumerRecord<>("events", encoded.partition(), offset, 0L, TimestampType.CREATE_TIME,
                encoded.key().length, encoded.value().length, encoded.key(), encoded.value(),
                encoded.headers(), Optional.of(5));
        return record;
    }
}
