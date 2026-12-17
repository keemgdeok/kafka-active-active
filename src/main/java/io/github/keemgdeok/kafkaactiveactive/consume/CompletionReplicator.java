package io.github.keemgdeok.kafkaactiveactive.consume;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongSupplier;

import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess;

public final class CompletionReplicator {
    static final int APPEND_BATCH_SIZE = 200;
    private final ConsumerSettings settings;
    private final Map<String, Object> clusterA;
    private final Map<String, Object> clusterB;
    private final LongSupplier wallClockMillis;

    public CompletionReplicator(ConsumerSettings settings, Map<String, Object> clusterA, Map<String, Object> clusterB) {
        this(settings, clusterA, clusterB, System::currentTimeMillis);
    }

    CompletionReplicator(ConsumerSettings settings, Map<String, Object> clusterA, Map<String, Object> clusterB,
                         LongSupplier wallClockMillis) {
        this.settings = Objects.requireNonNull(settings, "settings");
        KafkaAccess.requireIndependentBootstraps(clusterA, clusterB);
        KafkaAccess.writer(clusterA, settings.operationTimeout(), settings.maxEventBytes());
        KafkaAccess.writer(clusterB, settings.operationTimeout(), settings.maxEventBytes());
        this.clusterA = Map.copyOf(clusterA);
        this.clusterB = Map.copyOf(clusterB);
        this.wallClockMillis = Objects.requireNonNull(wallClockMillis, "wallClockMillis");
    }

    public synchronized Report runOnce() {
        long deadline = System.nanoTime() + Duration.ofMinutes(5).toNanos();
        try (var a = new CompletionLedger(settings, clusterA); var b = new CompletionLedger(settings, clusterB)) {
            if (a.partitionCount() != b.partitionCount()) {
                throw new IllegalArgumentException(
                        "business topic partition count mismatch between clusters: "
                                + a.partitionCount() + " vs " + b.partitionCount());
            }
            a.requireGroupStopped();
            b.requireGroupStopped();
            a.fenceStoppedGroup();
            b.fenceStoppedGroup();
            var boundaryA = a.snapshot();
            var boundaryB = b.snapshot();
            if (boundaryA.clusterId().equals(boundaryB.clusterId())) {
                throw new IllegalArgumentException("completion replication requires independent clusters");
            }
            var allPartitions = EventConstraints.partitionIds(a.partitionCount());
            var merged = new MergedIndex(settings);
            a.replayEntries(boundaryA, allPartitions, deadline, entry -> merged.apply(entry, 0));
            b.replayEntries(boundaryB, allPartitions, deadline, entry -> merged.apply(entry, 1));
            merged.verifyCrossClusterConsistency();
            Long cutoffMillis = expiryCutoffMillis();
            long copiedA = flushMissing(a, merged.missingOn(0, cutoffMillis), deadline);
            long copiedB = flushMissing(b, merged.missingOn(1, cutoffMillis), deadline);
            long expiredA = cutoffMillis == null ? 0L : flushExpired(a, merged.expiredOn(0, cutoffMillis), deadline);
            long expiredB = cutoffMillis == null ? 0L : flushExpired(b, merged.expiredOn(1, cutoffMillis), deadline);
            a.verify(boundaryA);
            b.verify(boundaryB);
            requireTime(deadline);
            return new Report(merged.liveCount(cutoffMillis), copiedA, copiedB,
                    boundaryA.topicId(), boundaryB.topicId(), expiredA, expiredB);
        }
    }

    private Long expiryCutoffMillis() {
        if (settings.dedupWindow() == null) { return null; }
        long nowMillis = wallClockMillis.getAsLong();
        long windowMillis = settings.dedupWindow().toMillis();
        return nowMillis >= windowMillis ? nowMillis - windowMillis : 0L;
    }

    private long flushMissing(CompletionLedger target, List<CompletionMarker> missing, long deadline) {
        long copied = 0;
        for (int i = 0; i < missing.size(); i += APPEND_BATCH_SIZE) {
            requireTime(deadline);
            var chunk = missing.subList(i, Math.min(i + APPEND_BATCH_SIZE, missing.size()));
            long opDeadline = KafkaAccess.deadline(settings.operationTimeout());
            long batchDeadline = (deadline - opDeadline < 0) ? deadline : opDeadline;
            Set<String> confirmed = new HashSet<>(chunk.size());
            target.appendBatch(chunk, batchDeadline, confirmed);
            copied += chunk.size();
        }
        return copied;
    }

    private long flushExpired(CompletionLedger target, List<CompletionMarker> expired, long deadline) {
        long tombstoned = 0;
        for (int i = 0; i < expired.size(); i += APPEND_BATCH_SIZE) {
            requireTime(deadline);
            var chunk = expired.subList(i, Math.min(i + APPEND_BATCH_SIZE, expired.size()));
            long opDeadline = KafkaAccess.deadline(settings.operationTimeout());
            long batchDeadline = (deadline - opDeadline < 0) ? deadline : opDeadline;
            target.appendTombstoneBatch(chunk, batchDeadline);
            tombstoned += chunk.size();
        }
        return tombstoned;
    }

    private static void requireTime(long deadline) {
        if (Thread.currentThread().isInterrupted() || System.nanoTime() - deadline >= 0) {
            throw new IllegalStateException("completion reconciliation interrupted or its 5 minute deadline elapsed");
        }
    }

    static final class MergedIndex {
        private final ConsumerSettings settings;
        private final Map<String, Entry> entries = new HashMap<>();
        private long bytes;

        MergedIndex(ConsumerSettings settings) { this.settings = settings; }

        void add(CompletionMarker marker, int side) {
            apply(new CompletionMarker.Decoded(marker.id(), marker.partition(), marker), side);
        }

        void apply(CompletionMarker.Decoded decoded, int side) {
            if (decoded.isTombstone()) {
                var existing = entries.get(decoded.id());
                if (existing != null) {
                    existing.set(side, null);
                    if (existing.marker0 == null && existing.marker1 == null) {
                        entries.remove(decoded.id());
                        bytes -= entryBytes(decoded.id());
                    }
                }
                return;
            }
            var marker = decoded.marker();
            var existing = entries.get(marker.id());
            if (existing == null) {
                long cost = entryBytes(marker.id());
                if (entries.size() >= settings.maxCompletedEntries() || cost > settings.maxCompletedBytes() - bytes) {
                    throw new IllegalStateException("completion index limit exceeded");
                }
                existing = new Entry();
                existing.set(side, marker);
                entries.put(marker.id(), existing);
                bytes += cost;
                return;
            }
            CompletionMarker sameSide = existing.get(side);
            if (sameSide != null && !sameSide.matches(marker)) {
                throw new IllegalStateException("completion ID/key/payload conflict");
            }
            if (settings.dedupWindow() == null) {
                CompletionMarker peerSide = existing.get(1 - side);
                if (peerSide != null && !peerSide.matches(marker)) {
                    throw new IllegalStateException("completion ID/key/payload conflict");
                }
            }
            existing.set(side, mergeTimestamp(sameSide, marker));
        }

        void verifyCrossClusterConsistency() {
            for (var entry : entries.values()) {
                if (entry.marker0 != null && entry.marker1 != null && !entry.marker0.matches(entry.marker1)) {
                    throw new IllegalStateException("completion ID/key/payload conflict");
                }
            }
        }

        int size() { return entries.size(); }

        long bytes() { return bytes; }

        int liveCount(Long cutoffMillis) {
            if (cutoffMillis == null) { return entries.size(); }
            int count = 0;
            for (var entry : entries.values()) {
                if (!entry.effectiveMarker().isExpired(cutoffMillis)) { count++; }
            }
            return count;
        }

        List<CompletionMarker> missingOn(int targetSide) {
            return missingOn(targetSide, null);
        }

        List<CompletionMarker> missingOn(int targetSide, Long cutoffMillis) {
            var missing = new ArrayList<CompletionMarker>();
            for (var entry : entries.values()) {
                if (entry.get(targetSide) == null) {
                    var marker = entry.effectiveMarker();
                    if (cutoffMillis == null || !marker.isExpired(cutoffMillis)) {
                        missing.add(marker);
                    }
                }
            }
            return missing;
        }

        List<CompletionMarker> expiredOn(int side, long cutoffMillis) {
            var expired = new ArrayList<CompletionMarker>();
            for (var entry : entries.values()) {
                if (entry.get(side) != null && entry.effectiveMarker().isExpired(cutoffMillis)) {
                    expired.add(entry.effectiveMarker());
                }
            }
            return expired;
        }

        private static CompletionMarker mergeTimestamp(CompletionMarker a, CompletionMarker b) {
            if (a == null) { return b; }
            if (b == null) { return a; }
            if (!a.hasTimestamp()) { return a; }
            if (!b.hasTimestamp()) { return b; }
            return b.completedAtMillis() > a.completedAtMillis() ? b : a;
        }

        private static long entryBytes(String id) {
            return 192L + id.length() * 2L;
        }

        private static final class Entry {
            private CompletionMarker marker0;
            private CompletionMarker marker1;

            CompletionMarker get(int side) { return side == 0 ? marker0 : marker1; }

            void set(int side, CompletionMarker marker) {
                if (side == 0) { marker0 = marker; }
                else { marker1 = marker; }
            }

            CompletionMarker effectiveMarker() {
                return mergeTimestamp(marker0, marker1);
            }
        }
    }

    public record Report(int completedIds, long copiedToA, long copiedToB, String topicIdA, String topicIdB,
                         long expiredOnA, long expiredOnB) {
        public Report(int completedIds, long copiedToA, long copiedToB, String topicIdA, String topicIdB) {
            this(completedIds, copiedToA, copiedToB, topicIdA, topicIdB, 0L, 0L);
        }
    }
}
