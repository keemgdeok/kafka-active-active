package io.github.keemgdeok.kafkaactiveactive.consume;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;

final class DeliveryWindow {
    private final List<ConsumerRecord<byte[], byte[]>> raw;
    private final Map<String, CompletionMarker> identities = new LinkedHashMap<>();
    private final List<CompletionMarker> rawIdentities = new ArrayList<>();
    private final Map<Integer, OffsetAndMetadata> ends;
    private final CompletedIndex completed;
    private final Batch batch;

    DeliveryWindow(List<ConsumerRecord<byte[], byte[]>> raw, Map<Integer, OffsetAndMetadata> ends,
                   CompletedIndex completed, int maxEventBytes) {
        this(raw, ends, completed, maxEventBytes, EventConstraints.DEFAULT_PARTITION_COUNT);
    }

    DeliveryWindow(List<ConsumerRecord<byte[], byte[]>> raw, Map<Integer, OffsetAndMetadata> ends,
                   CompletedIndex completed, int maxEventBytes, int partitionCount) {
        EventConstraints.validatePartitionCount(partitionCount);
        this.raw = List.copyOf(raw);
        this.ends = Map.copyOf(ends);
        this.completed = completed;
        List<Batch.Delivery> deliveries = new ArrayList<>();
        Map<Integer, Long> previous = new HashMap<>();
        for (var record : raw) {
            Long oldOffset = previous.put(record.partition(), record.offset());
            if (oldOffset != null && record.offset() <= oldOffset) {
                throw new IllegalStateException("unordered input partition");
            }
            var marker = CompletionMarker.event(record, maxEventBytes, partitionCount);
            rawIdentities.add(marker);
            var old = identities.putIfAbsent(marker.id(), marker);
            var known = old != null ? old : completed.find(marker.id());
            if (known != null && !known.matches(marker)) {
                throw new IllegalStateException("event ID reused with a different key or payload: id=" + marker.id()
                        + ", partition=" + record.partition() + ", offset=" + record.offset());
            }
            if (!completed.contains(marker) && old == null) {
                deliveries.add(new Batch.Delivery(EventCodec.event(record, maxEventBytes, partitionCount),
                        record.partition(), record.offset()));
            }
        }
        batch = new Batch(deliveries);
    }

    Batch batch() { return batch; }
    long filtered() { return raw.size() - batch.records().size(); }

    Plan plan(ProcessedBatch processed) {
        if (!batch.owns(processed)) { throw new IllegalArgumentException("batch belongs to another poll"); }
        Map<String, CompletionMarker> selected = new HashMap<>();
        for (var delivery : batch.records().subList(0, processed.count())) {
            selected.put(delivery.event().eventId(), identities.get(delivery.event().eventId()));
        }
        completed.reserve(selected.values());
        Map<Integer, OffsetAndMetadata> next = new HashMap<>();
        raw.forEach(record -> next.put(record.partition(), ends.get(record.partition())));
        Map<Integer, OffsetAndMetadata> rewind = new HashMap<>();
        for (int i = 0; i < raw.size(); i++) {
            var record = raw.get(i);
            if (rewind.containsKey(record.partition())) { continue; }
            var marker = rawIdentities.get(i);
            if (!completed.contains(marker) && !selected.containsKey(marker.id())) {
                next.put(record.partition(), at(record));
                rewind.put(record.partition(), at(record));
            }
        }
        Map<Integer, List<CompletionMarker>> markers = new HashMap<>();
        selected.values().forEach(marker -> markers.computeIfAbsent(marker.partition(), ignored -> new ArrayList<>()).add(marker));
        return new Plan(Map.copyOf(next), Map.copyOf(rewind), markers);
    }

    Map<Integer, OffsetAndMetadata> beginnings() {
        Map<Integer, OffsetAndMetadata> starts = new HashMap<>();
        raw.forEach(record -> starts.putIfAbsent(record.partition(), at(record)));
        return starts;
    }

    private static OffsetAndMetadata at(ConsumerRecord<byte[], byte[]> record) {
        return new OffsetAndMetadata(record.offset(), record.leaderEpoch(), "");
    }

    record Plan(Map<Integer, OffsetAndMetadata> next, Map<Integer, OffsetAndMetadata> rewind, Map<Integer, List<CompletionMarker>> markers) {}
}
