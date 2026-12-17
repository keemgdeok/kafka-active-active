package io.github.keemgdeok.kafkaactiveactive.consume;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

final class CompletedIndex {
    private final ConsumerSettings settings;
    private final Map<String, CompletionMarker> entries = new HashMap<>();
    private long bytes;
    CompletedIndex(ConsumerSettings settings) { this.settings = settings; }
    boolean contains(CompletionMarker marker) {
        CompletionMarker old = entries.get(marker.id());
        if (old == null) { return false; }
        if (!old.matches(marker)) { throw new IllegalStateException("completion ID/key/payload conflict"); }
        return true;
    }
    void apply(CompletionMarker.Decoded entry) {
        if (entry.isTombstone()) {
            remove(entry.id());
        } else {
            add(entry.marker());
        }
    }
    void remove(String id) {
        CompletionMarker removed = entries.remove(id);
        if (removed != null) {
            bytes -= entryBytes(removed);
        }
    }
    void add(CompletionMarker marker) {
        CompletionMarker existing = entries.get(marker.id());
        if (existing == null) {
            long cost = entryBytes(marker);
            if (entries.size() >= settings.maxCompletedEntries() || cost > settings.maxCompletedBytes() - bytes) {
                throw new IllegalStateException("completion index limit exceeded");
            }
            entries.put(marker.id(), marker);
            bytes += cost;
        } else {
            if (!existing.matches(marker)) {
                throw new IllegalStateException("completion ID/key/payload conflict");
            }
            if (!existing.hasTimestamp() || !marker.hasTimestamp()) {
                if (existing.hasTimestamp()) { entries.put(marker.id(), marker); }
            } else if (marker.completedAtMillis() > existing.completedAtMillis()) {
                entries.put(marker.id(), marker);
            }
        }
    }
    private static long entryBytes(CompletionMarker marker) {
        return 192L + marker.id().length() * 2L;
    }
    long bytes() { return bytes; }
    void reserve(Collection<CompletionMarker> markers) {
        Map<String, CompletionMarker> extra = new HashMap<>();
        long extraBytes = 0;
        for (var marker : markers) {
            if (!contains(marker)) {
                var previous = extra.putIfAbsent(marker.id(), marker);
                if (previous != null && !previous.matches(marker)) {
                    throw new IllegalStateException("batch completion conflict");
                }
                if (previous == null) { extraBytes += 192L + marker.id().length() * 2L; }
            }
        }
        if (extra.size() > settings.maxCompletedEntries() - entries.size()
                || extraBytes > settings.maxCompletedBytes() - bytes) {
            throw new IllegalStateException("completion index limit exceeded");
        }
    }
    int size() { return entries.size(); }
    Collection<CompletionMarker> markers() { return java.util.List.copyOf(entries.values()); }
}
