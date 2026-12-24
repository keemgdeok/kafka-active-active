package io.github.keemgdeok.kafkaactiveactive.consume;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

import io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess;
import io.github.keemgdeok.kafkaactiveactive.internal.MetricsDispatch;
import io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener;

import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.TopicPartition;

/**
 * Single-cluster active Kafka consumer that filters already-completed event IDs using a compacted
 * Kafka completion ledger and commits completions atomically per partition with input offsets.
 *
 * <p>Thread confinement: create, {@link #poll(Duration)}, {@link #commit(ProcessedBatch)},
 * {@link #status()}, and {@link #close()} must all be called from the same owning thread.
 * {@link #commit(ProcessedBatch)} performs its Kafka I/O synchronously on that thread and returns
 * the final {@link CommitResult} directly.
 *
 * <p>Failure contract: if {@link #commit(ProcessedBatch)} returns {@link CommitResult.Status#UNKNOWN}
 * or {@link #poll(Duration)} throws a runtime exception, this instance enters a terminal state; close
 * and reopen the consumer on the same Kafka cluster so it replays completion history before resuming.
 */
public final class ActiveKafkaConsumer implements AutoCloseable {
    private static final long IDLE_IDENTITY_CHECK_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos();
    static final int SKIP_COMMIT_RECORD_THRESHOLD = 2_000;
    private static final System.Logger LOG = System.getLogger(ActiveKafkaConsumer.class.getName());
    private final Thread owner = Thread.currentThread();
    private final ConsumerSettings settings;
    private final Map<String, Object> peerProperties;
    private final KafkaConsumer<byte[], byte[]> input;
    private final CompletionLedger ledger;
    private final int partitionCount;
    private final String inputTopicId;
    private final java.util.function.BiConsumer<Integer, CommitPoint> commitHook;
    private final LongSupplier peerRetryClock;
    private final SdkMetricsListener metrics;
    private CompletionLedger peer;
    private CompletionLedger.Snapshot peerBoundary;
    private Long retryPeerAfterNanos;
    private final Map<Integer, KafkaProducer<byte[], byte[]>> transactions = new HashMap<>();
    private CompletedIndex completed;
    private CompletionLedger.Snapshot ledgerBoundary;
    private DeliveryWindow outstanding;
    private Batch empty = new Batch(List.of());
    private boolean closed;
    private String fatal;
    private final Map<Integer, OffsetAndMetadata> pendingSkipOffsets = new HashMap<>();
    private long pendingSkipRecords;
    private long skipCommitTransactions;
    private long filtered;
    private long delivered;
    private long lastIdentityCheckNanos;
    private long lastPolicyCheckNanos;
    private long lastPeerPolicyCheckNanos;

    public ActiveKafkaConsumer(ConsumerSettings settings, Map<String, Object> activeProperties,
                               Map<String, Object> peerProperties) {
        this(settings, activeProperties, peerProperties, SdkMetricsListener.NOOP);
    }

    public ActiveKafkaConsumer(ConsumerSettings settings, Map<String, Object> activeProperties,
                               Map<String, Object> peerProperties, SdkMetricsListener metrics) {
        this(settings, activeProperties, peerProperties, (partition, point) -> {}, System::nanoTime, metrics);
    }

    ActiveKafkaConsumer(ConsumerSettings settings, Map<String, Object> activeProperties,
                        Map<String, Object> peerProperties,
                        java.util.function.BiConsumer<Integer, CommitPoint> commitHook) {
        this(settings, activeProperties, peerProperties, commitHook, System::nanoTime, SdkMetricsListener.NOOP);
    }

    ActiveKafkaConsumer(ConsumerSettings settings, Map<String, Object> activeProperties,
                        Map<String, Object> peerProperties,
                        java.util.function.BiConsumer<Integer, CommitPoint> commitHook,
                        LongSupplier peerRetryClock) {
        this(settings, activeProperties, peerProperties, commitHook, peerRetryClock, SdkMetricsListener.NOOP);
    }

    ActiveKafkaConsumer(ConsumerSettings settings, Map<String, Object> activeProperties,
                        Map<String, Object> peerProperties,
                        java.util.function.BiConsumer<Integer, CommitPoint> commitHook,
                        LongSupplier peerRetryClock,
                        SdkMetricsListener metrics) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.commitHook = Objects.requireNonNull(commitHook, "commitHook");
        this.peerRetryClock = Objects.requireNonNull(peerRetryClock, "peerRetryClock");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        KafkaAccess.requireIndependentBootstraps(activeProperties, peerProperties);
        KafkaAccess.writer(peerProperties, settings.operationTimeout(), settings.maxEventBytes());
        this.peerProperties = Map.copyOf(peerProperties);
        ledger = new CompletionLedger(settings, activeProperties);
        partitionCount = ledger.partitionCount();
        KafkaConsumer<byte[], byte[]> reader = null;
        try {
            inputTopicId = ledger.businessTopicId();
            long now = System.nanoTime();
            lastIdentityCheckNanos = now;
            lastPolicyCheckNanos = now;
            var config = CompletionLedger.readerProperties(settings, activeProperties);
            config.put("group.id", settings.groupId());
            config.put("auto.offset.reset", "none");
            config.put("group.protocol", "classic");
            config.put("partition.assignment.strategy", RangeAssignor.class.getName());
            config.put("session.timeout.ms", 6_000);
            config.put("heartbeat.interval.ms", 500);
            long defaultPollIntervalMs = Math.max(120_000L,
                    settings.replayTimeout().toMillis() + settings.operationTimeout().toMillis());
            config.putIfAbsent("max.poll.interval.ms", (int) defaultPollIntervalMs);
            reader = new KafkaConsumer<>(config);
            input = reader;
            completed = new CompletedIndex(settings);
            input.subscribe(List.of(settings.topic()), new Assignments());
        } catch (Exception failure) {
            if (reader != null) { reader.close(CloseOptions.timeout(Duration.ZERO)); }
            ledger.close();
            if (failure instanceof InterruptedException) { Thread.currentThread().interrupt(); }
            throw new IllegalStateException("cannot initialize active Kafka consumer", failure);
        }
    }

    public Batch poll(Duration timeout) {
        requireUsable();
        if (timeout.isNegative() || timeout.compareTo(settings.operationTimeout()) > 0) {
            throw new IllegalArgumentException("poll timeout must be 0..operationTimeout");
        }
        if (outstanding != null) { throw new IllegalStateException("commit or close the outstanding batch before polling"); }
        try {
            var records = new ArrayList<org.apache.kafka.clients.consumer.ConsumerRecord<byte[], byte[]>>();
            var polled = input.poll(timeout);
            polled.forEach(records::add);
            if (records.isEmpty()) {
                if (!pendingSkipOffsets.isEmpty()) {
                    flushPendingSkipOffsets();
                }
                if (System.nanoTime() - lastIdentityCheckNanos >= IDLE_IDENTITY_CHECK_INTERVAL_NANOS) {
                    verifyInputIdentity();
                }
                return empty = new Batch(List.of());
            }
            if (System.nanoTime() - lastIdentityCheckNanos >= IDLE_IDENTITY_CHECK_INTERVAL_NANOS) {
                verifyInputIdentity();
            }
            Map<Integer, OffsetAndMetadata> ends = new HashMap<>();
            polled.nextOffsets().forEach((partition, next) -> ends.put(partition.partition(), next));
            outstanding = new DeliveryWindow(records, ends, completed, settings.maxEventBytes(), partitionCount);
            filtered += outstanding.filtered();
            if (outstanding.batch().isEmpty()) {
                DeliveryWindow.Plan skipPlan = outstanding.plan(outstanding.batch().processed());
                outstanding = null;
                pendingSkipOffsets.putAll(skipPlan.next());
                pendingSkipRecords += records.size();
                if (pendingSkipRecords >= SKIP_COMMIT_RECORD_THRESHOLD) {
                    flushPendingSkipOffsets();
                }
                return empty = new Batch(List.of());
            }
            delivered += outstanding.batch().records().size();
            return outstanding.batch();
        } catch (RuntimeException failure) {
            fatal = failure.getClass().getSimpleName();
            throw failure;
        }
    }

    public CommitResult commit(ProcessedBatch batch) {
        requireUsable();
        long startedAt = System.nanoTime();
        if (outstanding == null) {
            if (empty.owns(batch) && batch.count() == 0) {
                CommitResult result;
                if (!pendingSkipOffsets.isEmpty()) {
                    try {
                        flushPendingSkipOffsets();
                        result = new CommitResult(CommitResult.Status.CONFIRMED, Set.of(), Set.of());
                    } catch (RuntimeException failure) {
                        result = new CommitResult(CommitResult.Status.UNKNOWN, Set.of(), Set.of());
                    }
                } else {
                    result = new CommitResult(CommitResult.Status.CONFIRMED, Set.of(), Set.of());
                }
                emitCommitMetric(result, startedAt);
                return result;
            }
            throw new IllegalArgumentException("no matching outstanding batch");
        }
        DeliveryWindow.Plan plan = outstanding.plan(batch);
        Map<Integer, OffsetAndMetadata> offsetsToCommit = new HashMap<>(pendingSkipOffsets);
        offsetsToCommit.putAll(plan.next());
        Set<String> local = new HashSet<>();
        List<CompletionMarker> committedMarkers = new ArrayList<>();
        try {
            commitPartitions(offsetsToCommit, plan.markers(), local, committedMarkers);
            for (var entry : plan.rewind().entrySet()) {
                input.seek(new TopicPartition(settings.topic(), entry.getKey()), entry.getValue());
            }
            outstanding = null;
        } catch (RuntimeException failure) {
            fatal = failure.getClass().getSimpleName();
            closeTransactions();
            LOG.log(System.Logger.Level.WARNING, "completion commit UNKNOWN for group {0}; confirmed IDs={1}; failure={2}",
                    settings.groupId(), local.size(), failure.toString());
            var result = new CommitResult(CommitResult.Status.UNKNOWN, local, Set.of());
            emitCommitMetric(result, startedAt);
            return result;
        }
        var result = mirrorCompletions(local, committedMarkers);
        emitCommitMetric(result, startedAt);
        return result;
    }

    private void emitCommitMetric(CommitResult result, long startedAt) {
        Duration elapsed = Duration.ofNanos(Math.max(0L, System.nanoTime() - startedAt));
        MetricsDispatch.emit(() -> metrics.onConsumerCommit(settings.topic(), settings.groupId(), result, elapsed));
    }

    private void flushPendingSkipOffsets() {
        if (pendingSkipOffsets.isEmpty()) { return; }
        Map<Integer, OffsetAndMetadata> toCommit = Map.copyOf(pendingSkipOffsets);
        try {
            commitPartitions(toCommit, Map.of(), new HashSet<>(), new ArrayList<>());
            skipCommitTransactions += toCommit.size();
        } catch (RuntimeException failure) {
            fatal = failure.getClass().getSimpleName();
            closeTransactions();
            LOG.log(System.Logger.Level.WARNING, "skipped-offset commit failed for group {0}; failure={1}",
                    settings.groupId(), failure.toString());
            throw failure;
        }
    }

    private void commitPartitions(Map<Integer, OffsetAndMetadata> offsetsToCommit,
                                  Map<Integer, List<CompletionMarker>> markersByPartition,
                                  Set<String> local, List<CompletionMarker> committedMarkers) {
        long now = System.nanoTime();
        boolean fullPolicy = now - lastPolicyCheckNanos >= IDLE_IDENTITY_CHECK_INTERVAL_NANOS;
        ledger.verifyActiveCommit(ledgerBoundary, inputTopicId,
                KafkaAccess.deadline(settings.operationTimeout()), fullPolicy);
        lastIdentityCheckNanos = now;
        if (fullPolicy) { lastPolicyCheckNanos = now; }
        for (var entry : offsetsToCommit.entrySet()) {
            int partition = entry.getKey();
            TopicPartition topicPartition = new TopicPartition(settings.topic(), partition);
            var producer = transactions.get(partition);
            if (producer == null || !input.assignment().contains(topicPartition)) {
                throw new IllegalStateException("input partition no longer assigned");
            }
            var groupMetadata = input.groupMetadata();
            if (groupMetadata.generationId() < 0 || groupMetadata.memberId().isBlank()) {
                throw new IllegalStateException("consumer no longer has valid group membership");
            }
            var rawMarkers = markersByPartition.getOrDefault(partition, List.of());
            List<CompletionMarker> markers;
            if (settings.dedupWindow() != null && !rawMarkers.isEmpty()) {
                long completedAtMillis = System.currentTimeMillis();
                markers = new ArrayList<>(rawMarkers.size());
                for (var marker : rawMarkers) {
                    markers.add(marker.withCompletedAt(completedAtMillis));
                }
            } else {
                markers = rawMarkers;
            }
            producer.beginTransaction();
            for (var marker : markers) { producer.send(marker.record(settings.completionTopic())); }
            commitHook.accept(partition, CommitPoint.MARKERS_SENT);
            producer.sendOffsetsToTransaction(Map.of(topicPartition,
                    new OffsetAndMetadata(entry.getValue().offset(), entry.getValue().leaderEpoch(), offsetMetadata())),
                    groupMetadata);
            commitHook.accept(partition, CommitPoint.OFFSETS_STAGED);
            producer.commitTransaction();
            commitHook.accept(partition, CommitPoint.LOCAL_COMMITTED);
            pendingSkipOffsets.remove(partition);
            for (var marker : markers) {
                completed.add(marker);
                local.add(marker.id());
                committedMarkers.add(marker);
            }
        }
        if (pendingSkipOffsets.isEmpty()) {
            pendingSkipRecords = 0;
        }
    }

    long skipCommitTransactions() {
        requireOwner();
        return skipCommitTransactions;
    }

    private CommitResult mirrorCompletions(Set<String> local, List<CompletionMarker> markers) {
        if (markers.isEmpty()) {
            return new CommitResult(CommitResult.Status.CONFIRMED, local, Set.of());
        }
        if (retryPeerAfterNanos != null && retryPeerAfterNanos - peerRetryClock.getAsLong() > 0) {
            return new CommitResult(CommitResult.Status.LOCAL_ONLY, local, Set.of());
        }
        retryPeerAfterNanos = null;
        long deadline = KafkaAccess.deadline(settings.operationTimeout());
        Set<String> mirrored = new HashSet<>();
        try {
            boolean openedPeer = peer == null;
            if (openedPeer) {
                peer = new CompletionLedger(settings, peerProperties, deadline, partitionCount);
                peerBoundary = peer.snapshot(deadline);
                if (peerBoundary.clusterId().equals(ledgerBoundary.clusterId())) {
                    throw new IllegalStateException("peer aliases the active Kafka cluster");
                }
                lastPeerPolicyCheckNanos = System.nanoTime();
            }
            peer.appendBatch(markers, deadline, mirrored);
            long now = System.nanoTime();
            boolean fullPeerPolicy = !openedPeer && now - lastPeerPolicyCheckNanos >= IDLE_IDENTITY_CHECK_INTERVAL_NANOS;
            peer.verifyPeer(peerBoundary, deadline, fullPeerPolicy);
            if (fullPeerPolicy) { lastPeerPolicyCheckNanos = now; }
        } catch (RuntimeException unavailable) {
            LOG.log(System.Logger.Level.INFO, "completion peer unavailable for group {0}; local IDs={1}; failure={2}",
                    settings.groupId(), local.size(), unavailable.toString());
            if (peer != null) {
                try { peer.close(); } catch (RuntimeException ignored) { }
                peer = null;
            }
            peerBoundary = null;
            if (mirrored.isEmpty() && timedOut(unavailable)) {
                retryPeerAfterNanos = peerRetryClock.getAsLong() + settings.operationTimeout().toNanos();
            }
            return new CommitResult(CommitResult.Status.LOCAL_ONLY, local, mirrored);
        }
        return new CommitResult(CommitResult.Status.CONFIRMED, local, mirrored);
    }

    private static boolean timedOut(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof TimeoutException || cause instanceof org.apache.kafka.common.errors.TimeoutException) {
                return true;
            }
        }
        return false;
    }

    public RuntimeStatus status() {
        requireOwner();
        Set<Integer> assignment = new HashSet<>(transactions.keySet());
        return new RuntimeStatus(closed, fatal, Set.copyOf(assignment), completed.size(), delivered, filtered);
    }

    private void requireOwner() {
        if (Thread.currentThread() != owner) { throw new IllegalStateException("consumer must stay on its owning thread"); }
    }
    private void verifyInputIdentity() {
        if (!inputTopicId.equals(ledger.businessTopicId())) {
            throw new IllegalStateException("business topic identity changed; consumer recovery is required");
        }
        lastIdentityCheckNanos = System.nanoTime();
    }
    /** A stored leader epoch makes the client reject an offset whose events were lost and replaced. */
    private void seek(TopicPartition partition, OffsetAndMetadata committed, long start) {
        if (committed == null || committed.offset() == 0) { input.seek(partition, start); }
        else { input.seek(partition, committed); }
    }
    private String offsetMetadata() { return "kaa-ledger=" + ledgerBoundary.topicId() + ";input=" + inputTopicId; }
    private void requireUsable() {
        requireOwner();
        if (closed || fatal != null) { throw new IllegalStateException("consumer is closed or requires recovery: " + fatal); }
    }
    private void closeTransactions() {
        transactions.values().forEach(producer -> {
            try { producer.close(Duration.ZERO); } catch (RuntimeException ignored) { }
        });
        transactions.clear();
    }
    @Override public void close() {
        requireOwner();
        if (closed) { return; }
        if (!pendingSkipOffsets.isEmpty() && fatal == null && outstanding == null) {
            try { flushPendingSkipOffsets(); } catch (RuntimeException ignored) { }
        }
        closed = true;
        try { input.close(CloseOptions.timeout(settings.operationTimeout())); }
        finally {
            closeTransactions();
            try { ledger.close(); }
            finally { if (peer != null) { peer.close(); } }
        }
    }

    public record RuntimeStatus(boolean closed, String failure, Set<Integer> assignedPartitions,
                                int completedIds, long deliveredEvents, long filteredRecords) {}

    enum CommitPoint { MARKERS_SENT, OFFSETS_STAGED, LOCAL_COMMITTED }

    private final class Assignments implements ConsumerRebalanceListener {
        @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            if (outstanding != null) {
                outstanding.beginnings().forEach((partition, offset) -> {
                    TopicPartition topicPartition = new TopicPartition(settings.topic(), partition);
                    if (!partitions.contains(topicPartition) && input.assignment().contains(topicPartition)) {
                        input.seek(topicPartition, offset);
                    }
                });
                outstanding = null;
            }
            for (TopicPartition partition : partitions) {
                pendingSkipOffsets.remove(partition.partition());
                var producer = transactions.remove(partition.partition());
                if (producer != null) { producer.close(Duration.ZERO); }
            }
            if (pendingSkipOffsets.isEmpty()) { pendingSkipRecords = 0; }
        }
        @Override public void onPartitionsLost(Collection<TopicPartition> partitions) { onPartitionsRevoked(partitions); }
        @Override public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            for (TopicPartition partition : partitions) {
                pendingSkipOffsets.remove(partition.partition());
                transactions.computeIfAbsent(partition.partition(), ledger::transactionProducer);
            }
            if (pendingSkipOffsets.isEmpty()) { pendingSkipRecords = 0; }
            long replayStartedAt = System.nanoTime();
            ledgerBoundary = ledger.snapshot();
            completed = ledger.replay(ledgerBoundary, partitions.stream().map(TopicPartition::partition)
                    .collect(java.util.stream.Collectors.toSet()));
            Duration replayDuration = Duration.ofNanos(Math.max(0L, System.nanoTime() - replayStartedAt));
            int replayedIds = completed.size();
            MetricsDispatch.emit(() -> metrics.onCompletionReplay(
                    settings.topic(), settings.groupId(), replayedIds, replayDuration));
            LOG.log(System.Logger.Level.INFO, "completion replay group={0}, partitions={1}, IDs={2}, ledger={3}",
                    settings.groupId(), partitions.toString(), completed.size(), ledgerBoundary.topicId());
            var offsets = input.committed(Set.copyOf(partitions), settings.operationTimeout());
            offsets.values().stream().filter(java.util.Objects::nonNull).forEach(offset -> {
                if (!offset.metadata().equals(offsetMetadata())) {
                    throw new IllegalStateException("input offset belongs to missing/different completion history");
                }
            });
            var beginnings = input.beginningOffsets(partitions, settings.operationTimeout());
            if (settings.dedupWindow() == null) {
                if (beginnings.values().stream().anyMatch(offset -> offset != 0)) {
                    throw new IllegalStateException("business retained beginning was lost");
                }
                for (TopicPartition partition : partitions) {
                    var offset = offsets.get(partition);
                    seek(partition, offset, 0);
                }
            } else {
                for (TopicPartition partition : partitions) {
                    long beginning = beginnings.get(partition);
                    var offset = offsets.get(partition);
                    if (offset != null && offset.offset() < beginning) {
                        throw new IllegalStateException(
                                "business retained beginning advanced past committed consumer offset on partition "
                                        + partition.partition());
                    }
                    seek(partition, offset, beginning);
                }
            }
        }
    }
}
