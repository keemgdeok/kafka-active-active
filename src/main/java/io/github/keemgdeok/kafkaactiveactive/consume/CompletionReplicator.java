package io.github.keemgdeok.kafkaactiveactive.consume;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess;

public final class CompletionReplicator {
    static final int APPEND_BATCH_SIZE = 200;
    private final ConsumerSettings settings;
    private final Map<String, Object> clusterA;
    private final Map<String, Object> clusterB;

    public CompletionReplicator(ConsumerSettings settings, Map<String, Object> clusterA, Map<String, Object> clusterB) {
        this.settings = Objects.requireNonNull(settings, "settings");
        KafkaAccess.requireIndependentBootstraps(clusterA, clusterB);
        KafkaAccess.writer(clusterA, settings.operationTimeout(), settings.maxEventBytes());
        KafkaAccess.writer(clusterB, settings.operationTimeout(), settings.maxEventBytes());
        this.clusterA = Map.copyOf(clusterA);
        this.clusterB = Map.copyOf(clusterB);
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
            a.replay(boundaryA, allPartitions, deadline, marker -> merged.add(marker, 0));
            b.replay(boundaryB, allPartitions, deadline, marker -> merged.add(marker, 1));
            long copiedA = flushMissing(a, merged.missingOn(0), deadline);
            long copiedB = flushMissing(b, merged.missingOn(1), deadline);
            a.verify(boundaryA);
            b.verify(boundaryB);
            requireTime(deadline);
            return new Report(merged.size(), copiedA, copiedB, boundaryA.topicId(), boundaryB.topicId());
        }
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
            var existing = entries.get(marker.id());
            if (existing == null) {
                long cost = 192L + marker.id().length() * 2L;
                if (entries.size() >= settings.maxCompletedEntries() || cost > settings.maxCompletedBytes() - bytes) {
                    throw new IllegalStateException("completion index limit exceeded");
                }
                existing = new Entry(marker);
                entries.put(marker.id(), existing);
                bytes += cost;
            } else if (!existing.marker.matches(marker)) {
                throw new IllegalStateException("completion ID/key/payload conflict");
            }
            existing.presentMask |= (byte) (1 << side);
        }

        int size() { return entries.size(); }

        List<CompletionMarker> missingOn(int targetSide) {
            int bit = 1 << targetSide;
            var missing = new ArrayList<CompletionMarker>();
            for (var entry : entries.values()) {
                if ((entry.presentMask & bit) == 0) { missing.add(entry.marker); }
            }
            return missing;
        }

        private static final class Entry {
            private final CompletionMarker marker;
            private byte presentMask;
            private Entry(CompletionMarker marker) { this.marker = marker; }
        }
    }

    public record Report(int completedIds, long copiedToA, long copiedToB, String topicIdA, String topicIdB) {}
}
