package io.github.keemgdeok.kafkaactiveactive.repair;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BinaryOperator;
import java.util.function.Function;
import java.util.function.LongSupplier;

import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess;
import io.github.keemgdeok.kafkaactiveactive.internal.MetricsDispatch;
import io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener;
import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;

/**
 * Bounded, full-history reconciliation between two independent Kafka deployments.
 *
 * <p>Each {@link #runOnce()} captures finite log boundaries (cluster ID, topic ID, partition offsets,
 * and leader epochs), indexes all unique events up to those boundaries within configured entry and
 * estimated-byte limits, and copies only missing events as v2 replicas to the peer. Runs fail
 * closed on payload conflicts, topology/retention violations, log identity changes, or limit/deadline
 * breaches. Run at most one repair owner per topic and close it at shutdown.
 */
public final class RepairService implements AutoCloseable {
    private static final int COPY_BATCH_RECORDS = 64;
    private static final long COPY_BATCH_BYTES = 1024L * 1024;
    private static final System.Logger LOG = System.getLogger(RepairService.class.getName());
    private final RepairConfig config;
    private final Function<RepairLog.Deadline, RepairLog> openA;
    private final Function<RepairLog.Deadline, RepairLog> openB;
    private final LongSupplier clock;
    private final SdkMetricsListener metrics;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ReentrantLock runLock = new ReentrantLock();
    private final ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1,
            Thread.ofPlatform().daemon().name("kaa-repair").factory());
    private final AtomicReference<Status> status = new AtomicReference<>(new Status(false, null, null));
    private boolean started;

    public RepairService(RepairConfig config, Map<String, Object> clusterA, Map<String, Object> clusterB) {
        this(config, clusterA, clusterB, SdkMetricsListener.NOOP);
    }

    public RepairService(RepairConfig config, Map<String, Object> clusterA, Map<String, Object> clusterB,
                         SdkMetricsListener metrics) {
        this(config, validatedFactory(config, clusterA, clusterB, true),
                validatedFactory(config, clusterA, clusterB, false), System::nanoTime, metrics);
    }

    private static Function<RepairLog.Deadline, RepairLog> validatedFactory(
            RepairConfig config, Map<String, Object> clusterA, Map<String, Object> clusterB, boolean first) {
        if (first) { KafkaAccess.requireIndependentBootstraps(clusterA, clusterB); }
        return factory(config, first ? clusterA : clusterB);
    }

    private static Function<RepairLog.Deadline, RepairLog> factory(RepairConfig config, Map<String, Object> values) {
        KafkaAccess.writer(values, Duration.ofSeconds(5),
                Duration.ofMillis(Math.min(1_000L, config.runTimeout().toMillis())), config.maxEventBytes());
        Map<String, Object> properties = Map.copyOf(values);
        return deadline -> new KafkaRepairLog(config, properties, deadline);
    }

    RepairService(RepairConfig config, Function<RepairLog.Deadline, RepairLog> openA,
                  Function<RepairLog.Deadline, RepairLog> openB, LongSupplier clock) {
        this(config, openA, openB, clock, SdkMetricsListener.NOOP);
    }

    RepairService(RepairConfig config, Function<RepairLog.Deadline, RepairLog> openA,
                  Function<RepairLog.Deadline, RepairLog> openB, LongSupplier clock, SdkMetricsListener metrics) {
        this.config = Objects.requireNonNull(config, "config");
        this.openA = Objects.requireNonNull(openA, "openA");
        this.openB = Objects.requireNonNull(openB, "openB");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    public synchronized void start() {
        requireOpen();
        if (!started) {
            started = true;
            scheduler.scheduleWithFixedDelay(() -> {
                try {
                    runOnce();
                } catch (RepairException expected) {
                }
            }, 0, config.interval().toNanos(), TimeUnit.NANOSECONDS);
        }
    }

    public Status status() {
        return status.get();
    }

    public RepairReport runOnce() {
        requireOpen();
        if (!runLock.tryLock()) {
            throw new RepairException(RepairException.Reason.BUSY, "another repair run is active");
        }
        String runId = UUID.randomUUID().toString();
        Instant startedAt = Instant.now();
        long startedNanos = clock.getAsLong();
        long[] copied = new long[2];
        status.updateAndGet(previous -> new Status(true, previous.lastCompleted(), previous.lastFailure()));
        try {
            requireOpen();
            var deadline = new RepairLog.Deadline(config.runTimeout(), clock, closed::get);
            RepairReport report;
            try (RepairLog a = openA.apply(deadline); RepairLog b = openB.apply(deadline)) {
                boolean finite = config.retentionMode() == RetentionMode.FINITE_WINDOW;
                var initialA = a.capture();
                var initialB = b.capture();
                requireRetainedBeginning(initialA, finite);
                requireRetainedBeginning(initialB, finite);
                LOG.log(System.Logger.Level.INFO, "repair {0} initial A={1}, B={2}", runId, initialA, initialB);
                if (initialA.clusterId().equals(initialB.clusterId())) {
                    throw new RepairException(RepairException.Reason.INVALID_TOPOLOGY,
                            "A and B identify the same Kafka cluster");
                }
                if (initialA.partitions().size() != initialB.partitions().size()) {
                    throw new RepairException(RepairException.Reason.INVALID_TOPOLOGY,
                            "A and B have different partition counts: "
                                    + initialA.partitions().size() + " vs " + initialB.partitions().size());
                }
                int partitionCount = initialA.partitions().size();
                Map<Integer, Long> startA;
                Map<Integer, Long> startB;
                if (finite) {
                    var wmA = a.readWatermarks(initialA, initialB);
                    var wmB = b.readWatermarks(initialB, initialA);
                    var verifiedA = verifiedPositions(initialA, wmA, wmB);
                    var verifiedB = verifiedPositions(initialB, wmA, wmB);
                    var truncated = new HashSet<>(a.truncated(verifiedA));
                    truncated.addAll(b.truncated(verifiedB));
                    if (!truncated.isEmpty()) {
                        LOG.log(System.Logger.Level.WARNING,
                                "repair {0} found verified events missing from partitions {1}; comparing them from offset 0",
                                runId, truncated);
                        verifiedA.keySet().removeAll(truncated);
                        verifiedB.keySet().removeAll(truncated);
                    }
                    startA = starts(verifiedA, partitionCount);
                    startB = starts(verifiedB, partitionCount);
                    verifyWithinWatermarks(initialA, startA, "A");
                    verifyWithinWatermarks(initialB, startB, "B");
                } else {
                    startA = zeros(partitionCount);
                    startB = zeros(partitionCount);
                }
                RepairIndex index = new RepairIndex(config, partitionCount);
                scan(a, initialA, startA, finite ? startA : null, index, 0, deadline);
                scan(b, initialB, startB, finite ? startB : null, index, 1, deadline);

                var boundaryA = a.capture();
                var boundaryB = b.capture();
                initialA.requireContinuation(boundaryA, finite ? startA : null);
                initialB.requireContinuation(boundaryB, finite ? startB : null);
                LOG.log(System.Logger.Level.INFO, "repair {0} finite boundary A={1}, B={2}", runId, boundaryA, boundaryB);
                scan(a, boundaryA, ends(initialA), finite ? startA : null, index, 0, deadline);
                scan(b, boundaryB, ends(initialB), finite ? startB : null, index, 1, deadline);
                a.verify(boundaryA, finite ? startA : null);
                b.verify(boundaryB, finite ? startB : null);

                if (index.hasMissingOn(1)) {
                    copyMissingRecords(a, b, boundaryA, startA, startB, index, 0, copied, deadline);
                }
                if (index.hasMissingOn(0)) {
                    copyMissingRecords(b, a, boundaryB, startB, startA, index, 1, copied, deadline);
                }
                index.requireFullyCopied(finite ? startA : null, finite ? startB : null);
                a.verify(boundaryA, finite ? startA : null);
                b.verify(boundaryB, finite ? startB : null);
                if (finite) {
                    long nowMillis = Instant.now().toEpochMilli();
                    var nextWatermarks = new ArrayList<RepairWatermark>(partitionCount);
                    for (int partition = 0; partition < partitionCount; partition++) {
                        nextWatermarks.add(RepairWatermark.of(boundaryA, boundaryB, partition, nowMillis));
                    }
                    a.writeWatermarks(nextWatermarks);
                    b.writeWatermarks(nextWatermarks);
                }
                deadline.remaining();
                report = new RepairReport(runId, startedAt, Instant.now(), boundaryA, boundaryB,
                        index.size(), index.records(), index.bytes(), copied[0], copied[1]);
            }
            status.set(new Status(false, report, null));
            LOG.log(System.Logger.Level.INFO, "repair completed: {0}", report);
            Duration elapsed = Duration.ofNanos(Math.max(0L, clock.getAsLong() - startedNanos));
            MetricsDispatch.emit(() -> metrics.onRepairCompleted(config.topic(), report, elapsed));
            return report;
        } catch (RuntimeException failure) {
            RepairException classified = failure instanceof RepairException repair ? repair : new RepairException(
                    RepairException.Reason.CLIENT_FAILURE, "Kafka repair operation failed", failure);
            status.updateAndGet(previous -> new Status(false, previous.lastCompleted(),
                    new Failure(runId, classified.reason(), classified.getMessage(), Instant.now(), copied[0], copied[1])));
            LOG.log(System.Logger.Level.WARNING, "repair {0} failed: {1}; ACKed copies to A={2}, B={3}",
                    runId, classified.reason(), copied[0], copied[1]);
            Duration elapsed = Duration.ofNanos(Math.max(0L, clock.getAsLong() - startedNanos));
            MetricsDispatch.emit(() -> metrics.onRepairFailed(
                    config.topic(), classified.reason(), classified.getMessage(), elapsed));
            throw classified;
        } finally {
            runLock.unlock();
        }
    }

    private static Map<Integer, OffsetAndMetadata> verifiedPositions(RepairReport.LogBoundary side,
                                                                     Map<Integer, RepairWatermark> wmA,
                                                                     Map<Integer, RepairWatermark> wmB) {
        var older = Comparator.comparingLong(OffsetAndMetadata::offset)
                .thenComparing(position -> position.leaderEpoch().orElseThrow());
        var positions = new java.util.HashMap<Integer, OffsetAndMetadata>();
        wmA.forEach((partition, a) -> {
            var b = wmB.get(partition);
            if (b != null) {
                positions.put(partition, BinaryOperator.minBy(older).apply(a.positionFor(side), b.positionFor(side)));
            }
        });
        return positions;
    }

    private static Map<Integer, Long> starts(Map<Integer, OffsetAndMetadata> verified, int partitionCount) {
        var starts = new java.util.HashMap<>(zeros(partitionCount));
        verified.forEach((partition, position) -> starts.put(partition, position.offset()));
        return Map.copyOf(starts);
    }

    private static void verifyWithinWatermarks(RepairReport.LogBoundary boundary,
                                               Map<Integer, Long> starts, String label) {
        for (var entry : boundary.partitions().entrySet()) {
            int partition = entry.getKey();
            var bounds = entry.getValue();
            long start = starts.get(partition);
            if (bounds.beginning() > start) {
                throw new RepairException(RepairException.Reason.LOG_CHANGED,
                        "cluster " + label + " partition " + partition + " beginning offset "
                                + bounds.beginning() + " exceeds verified watermark " + start);
            }
            if (start > bounds.end()) {
                throw new RepairException(RepairException.Reason.LOG_CHANGED,
                        "cluster " + label + " partition " + partition + " verified watermark "
                                + start + " exceeds log end " + bounds.end());
            }
        }
    }

    private static Map<Integer, Long> zeros(int partitionCount) {
        var offsets = new java.util.HashMap<Integer, Long>(partitionCount);
        for (int partition = 0; partition < partitionCount; partition++) {
            offsets.put(partition, 0L);
        }
        return Map.copyOf(offsets);
    }

    private static Map<Integer, Long> ends(RepairReport.LogBoundary boundary) {
        var offsets = new java.util.HashMap<Integer, Long>(boundary.partitions().size());
        boundary.partitions().forEach((partition, bounds) -> offsets.put(partition, bounds.end()));
        return Map.copyOf(offsets);
    }

    private static void requireRetainedBeginning(RepairReport.LogBoundary boundary, boolean finite) {
        int count = boundary.partitions().size();
        if (!EventConstraints.isValidPartitionCount(count)
                || !boundary.partitions().keySet().equals(EventConstraints.partitionIds(count))) {
            throw new RepairException(RepairException.Reason.INVALID_TOPOLOGY,
                    "expected an even number (2.." + EventConstraints.MAX_PARTITION_COUNT
                            + ") of contiguous partitions starting at 0");
        }
        if (boundary.partitions().values().stream().anyMatch(p ->
                (!finite && p.beginning() != 0) || p.beginning() < 0
                        || p.end() < p.beginning() || p.leaderEpoch() < 0)) {
            throw new RepairException(RepairException.Reason.LOG_CHANGED, "retained beginning or epoch is unavailable");
        }
    }

    private static void scan(RepairLog log, RepairReport.LogBoundary boundary, Map<Integer, Long> from,
                             Map<Integer, Long> verifiedStarts, RepairIndex index, int side,
                             RepairLog.Deadline deadline) {
        log.scan(boundary, from, record -> {
            deadline.remaining();
            index.add(record, side);
        });
        log.verify(boundary, verifiedStarts);
    }

    private static void copyMissingRecords(RepairLog source, RepairLog target, RepairReport.LogBoundary boundary,
                                           Map<Integer, Long> sourceStarts, Map<Integer, Long> targetStarts,
                                           RepairIndex index, int side, long[] copied, RepairLog.Deadline deadline) {
        var pending = new ArrayList<ConsumerRecord<byte[], byte[]>>(COPY_BATCH_RECORDS);
        var queued = new HashSet<String>();
        long[] pendingBytes = new long[1];
        Runnable flush = () -> {
            if (pending.isEmpty()) { return; }
            target.appendBatch(pending, acked -> {
                index.copied(acked, 1 - side);
                copied[1 - side]++;
            });
            pending.clear();
            queued.clear();
            pendingBytes[0] = 0;
        };
        source.scan(boundary, sourceStarts, record -> {
            deadline.remaining();
            String id = index.missingIdOnOtherSide(record, side,
                    targetStarts.getOrDefault(record.partition(), 0L));
            if (id != null && !queued.contains(id)) {
                long bytes = (long) record.key().length + record.value().length + EventConstraints.RECORD_OVERHEAD_BYTES;
                if (!pending.isEmpty() && (pending.size() >= COPY_BATCH_RECORDS
                        || pendingBytes[0] + bytes > COPY_BATCH_BYTES)) {
                    flush.run();
                }
                queued.add(id);
                pending.add(record);
                pendingBytes[0] += bytes;
            }
        });
        flush.run();
    }

    private void requireOpen() {
        if (closed.get()) {
            throw new RepairException(RepairException.Reason.CLOSED, "repair service is closed");
        }
    }

    @Override
    public synchronized void close() {
        closed.set(true);
        scheduler.shutdownNow();
        try {
            if (!runLock.tryLock(5, TimeUnit.SECONDS)) {
                throw new RepairException(RepairException.Reason.BUSY, "active repair did not stop within 5 seconds");
            }
            runLock.unlock();
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new RepairException(RepairException.Reason.CLOSED, "interrupted while awaiting repair shutdown", failure);
        }
    }

    public record Status(boolean running, RepairReport lastCompleted, Failure lastFailure) {}
    public record Failure(String runId, RepairException.Reason reason, String message, Instant occurredAt,
                          long copiedToA, long copiedToB) {}
}
