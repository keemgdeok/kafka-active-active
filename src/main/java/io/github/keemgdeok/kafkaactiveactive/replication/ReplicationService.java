package io.github.keemgdeok.kafkaactiveactive.replication;

import static io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.await;
import static io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.deadline;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.WakeupException;
import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;
import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess;
import io.github.keemgdeok.kafkaactiveactive.internal.MetricsDispatch;
import io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener;

/**
 * Bidirectional streaming replicator for v2 RAW records between two independent Kafka deployments.
 *
 * <p>Each direction copies RAW records to the same partition on the peer as REPLICA records, then
 * atomically commits confirmation receipts and source offsets in a source-local Kafka transaction.
 * Run one owner per topic and Kafka pair, call {@link #start()} to begin background workers, monitor
 * health via {@link #status()}, and call {@link #close()} before starting a replacement owner.
 */
public final class ReplicationService implements AutoCloseable {
    public enum State { STOPPED, CONNECTING, RUNNING, RETRYING, FAILED, CLOSED }
    public record DirectionStatus(State state, LogIdentity source, LogIdentity target,
                                  Map<Integer, Long> committedOffsets, long replicatedRecords, String failure) {
        public DirectionStatus { committedOffsets = Map.copyOf(committedOffsets); }
    }
    public record Status(DirectionStatus aToB, DirectionStatus bToA, boolean closed) {}
    enum Stage { BATCH_READ, BEFORE_TARGET_APPEND, AFTER_TARGET_ACK, BEFORE_SOURCE_COMMIT, AFTER_SOURCE_COMMIT }
    record FaultPoint(Stage stage, int sourceSide, int partition, long offset, int batchSize) {}
    static final int TARGET_PIPELINE_SIZE = 16;
    private static final int MIN_BATCH_BYTES = 1024 * 1024;
    private static final long IDENTITY_PROBE_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos();
    private static final System.Logger LOG = System.getLogger(ReplicationService.class.getName());
    private final ReplicationConfig config;
    private final Consumer<FaultPoint> hook;
    private final LongSupplier budgetClock;
    private final SdkMetricsListener metrics;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Direction aToB;
    private final Direction bToA;
    private boolean started;

    public ReplicationService(ReplicationConfig config, Map<String, Object> a, Map<String, Object> b) {
        this(config, a, b, SdkMetricsListener.NOOP);
    }
    public ReplicationService(ReplicationConfig config, Map<String, Object> a, Map<String, Object> b,
                              SdkMetricsListener metrics) {
        this(config, a, b, ignored -> {}, System::nanoTime, metrics);
    }
    ReplicationService(ReplicationConfig config, Map<String, Object> a, Map<String, Object> b,
                       Consumer<FaultPoint> hook) {
        this(config, a, b, hook, System::nanoTime, SdkMetricsListener.NOOP);
    }
    ReplicationService(ReplicationConfig config, Map<String, Object> a, Map<String, Object> b,
                       Consumer<FaultPoint> hook, LongSupplier budgetClock) {
        this(config, a, b, hook, budgetClock, SdkMetricsListener.NOOP);
    }
    ReplicationService(ReplicationConfig config, Map<String, Object> a, Map<String, Object> b,
                       Consumer<FaultPoint> hook, LongSupplier budgetClock, SdkMetricsListener metrics) {
        this.budgetClock = java.util.Objects.requireNonNull(budgetClock, "budgetClock");
        this.config = java.util.Objects.requireNonNull(config, "config");
        this.hook = java.util.Objects.requireNonNull(hook, "hook");
        this.metrics = java.util.Objects.requireNonNull(metrics, "metrics");
        KafkaAccess.requireIndependentBootstraps(a, b);
        for (var map : List.of(a, b)) {
            KafkaAccess.writer(map, config.operationTimeout(), config.maxEventBytes());
        }
        aToB = new Direction(0, Map.copyOf(a), Map.copyOf(b));
        bToA = new Direction(1, Map.copyOf(b), Map.copyOf(a));
    }
    public synchronized void start() {
        if (closed.get()) { throw new IllegalStateException("replication service closed"); }
        if (!started) { started = true; aToB.thread.start(); bToA.thread.start(); }
    }
    public Status status() {
        return new Status(aToB.status.get(), bToA.status.get(),
                closed.get() && !aToB.thread.isAlive() && !bToA.thread.isAlive());
    }
    @Override public void close() {
        long end = deadline(config.closeTimeout());
        synchronized (this) {
            if (closed.compareAndSet(false, true)) {
                for (var direction : List.of(aToB, bToA)) {
                    var consumer = direction.reader;
                    if (consumer != null) { consumer.wakeup(); }
                    direction.thread.interrupt();
                }
            }
        }
        for (var direction : List.of(aToB, bToA)) {
            try {
                long remaining = end - System.nanoTime();
                if (direction.thread.isAlive() && remaining > 0) {
                    TimeUnit.NANOSECONDS.timedJoin(direction.thread, remaining);
                }
            } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); break; }
        }
        if (aToB.thread.isAlive() || bToA.thread.isAlive()) {
            throw new IllegalStateException("replication workers did not stop within closeTimeout");
        }
    }

    private final class Direction {
        private final int side;
        private final Map<String, Object> sourceProperties;
        private final Map<String, Object> targetProperties;
        private final AtomicReference<DirectionStatus> status = new AtomicReference<>(
                new DirectionStatus(State.STOPPED, null, null, Map.of(), 0, null));
        private final Thread thread;
        private volatile KafkaConsumer<byte[], byte[]> reader;
        private long copied;

        Direction(int side, Map<String, Object> source, Map<String, Object> target) {
            this.side = side; sourceProperties = source; targetProperties = target;
            thread = Thread.ofPlatform().daemon().name("kaa-replication-" + side).unstarted(this::run);
        }
        private void publish(State state, LogIdentity source, LogIdentity target, Map<Integer, Long> offsets,
                             String failure) {
            status.set(new DirectionStatus(state, source, target, offsets, copied, failure));
        }
        private void run() {
            try {
                while (!closed.get()) {
                    publish(State.CONNECTING, null, null, Map.of(), null);
                    try (var source = new KafkaAccess(sourceProperties, config.operationTimeout());
                         var target = new KafkaAccess(targetProperties, config.operationTimeout())) {
                        long end = deadline(config.operationTimeout());
                        var pendingSource = source.beginIdentity(config.topic(), true, 0, config.retentionMode());
                        var pendingTarget = target.beginIdentity(config.topic(), true, 0, config.retentionMode());
                        var sourceTopic = pendingSource.finishTopic(end);
                        var targetTopic = pendingTarget.finishTopic(end);
                        if (sourceTopic.partitionCount() != targetTopic.partitionCount()) {
                            throw new IllegalArgumentException(
                                    "business topic partition count mismatch between clusters: "
                                            + sourceTopic.partitionCount() + " vs " + targetTopic.partitionCount());
                        }
                        var sourceId = sourceTopic.identity();
                        var targetId = targetTopic.identity();
                        int partitionCount = sourceTopic.partitionCount();
                        config.groupId(sourceId, targetId);
                        publish(State.CONNECTING, sourceId, targetId, Map.of(), null);
                        source.confirmationTopic(config, partitionCount, end);
                        try (var session = new Session(sourceId, targetId, partitionCount, source, target)) {
                            replicateUntilClosed(source, target, session);
                        }
                    } catch (GenerationChanged changed) {
                    } catch (RuntimeException failure) {
                        if (closed.get()) { break; }
                        Throwable cause = failure;
                        boolean retryable = false;
                        for (Throwable current = failure; current != null; current = current.getCause()) {
                            cause = current;
                            if (current instanceof IllegalArgumentException || current instanceof IllegalStateException
                                    || current instanceof ProducerFencedException || current instanceof AuthorizationException
                                    || current instanceof AuthenticationException
                                    || current instanceof org.apache.kafka.clients.consumer.InvalidOffsetException) {
                                retryable = false;
                                break;
                            }
                            if (current instanceof RetriableException || current instanceof GenerationChanged
                                    || current instanceof org.apache.kafka.clients.consumer.CommitFailedException) {
                                retryable = true;
                            }
                        }
                        boolean fatal = !retryable;
                        var previous = status.get();
                        String failureMessage = cause.getClass().getSimpleName() + ": " + cause.getMessage();
                        publish(fatal ? State.FAILED : State.RETRYING, previous.source(), previous.target(),
                                previous.committedOffsets(), failureMessage);
                        MetricsDispatch.emit(() -> metrics.onReplicationFailure(
                                config.topic(), directionName(), failureMessage, fatal));
                        if (fatal) { LOG.log(System.Logger.Level.ERROR, "replication direction failed", failure); return; }
                        try { Thread.sleep(250); }
                        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); return; }
                    }
                }
            } finally {
                reader = null;
                if (closed.get()) {
                    var previous = status.get();
                    publish(State.CLOSED, previous.source(), previous.target(), previous.committedOffsets(), previous.failure());
                } else if (status.get().state() != State.FAILED) {
                    var previous = status.get();
                    publish(State.FAILED, previous.source(), previous.target(), previous.committedOffsets(),
                            "replication thread stopped unexpectedly");
                }
            }
        }
        private void replicateUntilClosed(KafkaAccess source, KafkaAccess target, Session session) {
            long nextProbe = System.nanoTime() + IDENTITY_PROBE_INTERVAL_NANOS;
            while (!closed.get()) {
                ConsumerRecords<byte[], byte[]> records;
                try { records = session.consumer.poll(Duration.ofMillis(250)); }
                catch (org.apache.kafka.clients.consumer.InvalidOffsetException invalid) {
                    requireSameLogIdentities(source, target, session, deadline(config.operationTimeout()), true);
                    throw invalid;
                }
                if (records.isEmpty()) {
                    if (System.nanoTime() >= nextProbe) {
                        requireSameLogIdentities(source, target, session, deadline(config.operationTimeout()), true);
                        nextProbe = System.nanoTime() + IDENTITY_PROBE_INTERVAL_NANOS;
                    }
                    continue;
                }
                if (System.nanoTime() >= nextProbe) {
                    requireSameLogIdentities(source, target, session, deadline(config.operationTimeout()), true);
                    nextProbe = System.nanoTime() + IDENTITY_PROBE_INTERVAL_NANOS;
                }
                var first = records.iterator().next();
                long batchStartedAt = System.nanoTime();
                hook.accept(new FaultPoint(Stage.BATCH_READ, side, first.partition(), first.offset(), records.count()));
                var acknowledgements = new ArrayList<ReplicationAck>();
                var progress = new HashMap<TopicPartition, OffsetAndMetadata>();
                var rewindOffsets = new HashMap<TopicPartition, OffsetAndMetadata>();
                records.forEach(r -> rewindOffsets.putIfAbsent(new TopicPartition(r.topic(), r.partition()),
                        new OffsetAndMetadata(r.offset(), r.leaderEpoch(), "")));
                long budgetEnd = budgetClock.getAsLong() + config.operationTimeout().toNanos();
                int handled = 0;
                long rawBytes = 0;
                long byteBudget = Math.max(MIN_BATCH_BYTES, config.maxEventBytes() + EventConstraints.RECORD_OVERHEAD_BYTES);
                boolean targetAckUnavailable = false;
                ConsumerRecord<byte[], byte[]> lastHandled = null;
                var iterator = records.iterator();
                while (iterator.hasNext() && !targetAckUnavailable) {
                    if (handled > 0 && budgetClock.getAsLong() >= budgetEnd) { break; }
                    var window = new ArrayList<PendingRecord>(TARGET_PIPELINE_SIZE);
                    int pendingRaws = 0;
                    boolean hitByteLimit = false;
                    while (iterator.hasNext() && pendingRaws < TARGET_PIPELINE_SIZE) {
                        var record = iterator.next();
                        var identity = EventCodec.identity(record, config.maxEventBytes(), session.partitionCount);
                        if (EventCodec.kind(record) == EventCodec.Kind.RAW) {
                            long bytes = (long) record.key().length + record.value().length
                                    + identity.id().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                                    + EventConstraints.RECORD_OVERHEAD_BYTES;
                            if ((handled > 0 || pendingRaws > 0) && rawBytes + bytes > byteBudget) {
                                hitByteLimit = true;
                                break;
                            }
                            try {
                                point(Stage.BEFORE_TARGET_APPEND, record);
                                var future = session.targetProducer.send(
                                        EventCodec.replica(config.topic(), record, config.maxEventBytes(),
                                                session.partitionCount));
                                window.add(new PendingRecord(record, identity, future));
                                rawBytes += bytes;
                                pendingRaws++;
                            } catch (RetriableException retry) { targetAckUnavailable = true; break; }
                        } else {
                            window.add(new PendingRecord(record, identity, null));
                        }
                    }
                    long appendDeadline = deadline(config.operationTimeout());
                    for (var item : window) {
                        if (item.future() != null) {
                            try {
                                var metadata = await(item.future(), appendDeadline);
                                if (!metadata.hasOffset() || metadata.partition() != item.record().partition()) {
                                    throw new IllegalStateException("target did not ACK the expected partition");
                                }
                                point(Stage.AFTER_TARGET_ACK, item.record());
                                acknowledgements.add(new ReplicationAck(EventCodec.attempt(item.record()),
                                        item.identity().id(), item.identity().hash(),
                                        item.record().partition(), session.sourceId, item.record().offset(),
                                        session.targetId, metadata.offset()));
                            } catch (RetriableException retry) { targetAckUnavailable = true; break; }
                        }
                        progress.put(new TopicPartition(item.record().topic(), item.record().partition()),
                                new OffsetAndMetadata(item.record().offset() + 1, item.record().leaderEpoch(), ""));
                        handled++;
                        lastHandled = item.record();
                    }
                    if (hitByteLimit) { break; }
                }
                if (handled > 0) {
                    for (var partition : records.partitions()) {
                        var next = progress.get(partition);
                        var batch = records.records(partition);
                        if (next != null && next.offset() == batch.getLast().offset() + 1) {
                            progress.put(partition, records.nextOffsets().get(partition));
                        }
                    }
                    long end = deadline(config.operationTimeout());
                    boolean fullProbe = System.nanoTime() >= nextProbe;
                    requireSameLogIdentities(source, target, session, end, fullProbe);
                    if (fullProbe) { nextProbe = System.nanoTime() + IDENTITY_PROBE_INTERVAL_NANOS; }
                    commitSourceProgress(session, acknowledgements, progress, lastHandled, end);
                    if (!acknowledgements.isEmpty()) {
                        Duration elapsed = Duration.ofNanos(Math.max(0L, System.nanoTime() - batchStartedAt));
                        int replicated = acknowledgements.size();
                        MetricsDispatch.emit(() -> metrics.onReplicationBatch(
                                config.topic(), directionName(), replicated, elapsed));
                    }
                }
                if (handled < records.count()) {
                    progress.forEach(rewindOffsets::put);
                    session.pausedForRetry = true;
                    session.consumer.pause(session.consumer.assignment());
                    if (targetAckUnavailable) {
                        publish(State.RETRYING, session.sourceId, session.targetId,
                                status.get().committedOffsets(), "target ACK unavailable");
                        MetricsDispatch.emit(() -> metrics.onReplicationFailure(
                                config.topic(), directionName(), "target ACK unavailable", false));
                    }
                    session.consumer.poll(targetAckUnavailable ? Duration.ofMillis(250) : Duration.ZERO).forEach(r -> {
                        var tp = new TopicPartition(r.topic(), r.partition());
                        var next = new OffsetAndMetadata(r.offset(), r.leaderEpoch(), "");
                        rewindOffsets.merge(tp, next, (left, right) -> left.offset() <= right.offset() ? left : right);
                    });
                    for (var entry : rewindOffsets.entrySet()) {
                        if (session.consumer.assignment().contains(entry.getKey())) {
                            session.consumer.seek(entry.getKey(), entry.getValue());
                        }
                    }
                    session.pausedForRetry = false;
                    session.consumer.resume(session.consumer.assignment());
                }
            }
        }

        private void commitSourceProgress(Session session, List<ReplicationAck> acknowledgements,
                                          Map<TopicPartition, OffsetAndMetadata> progress,
                                          ConsumerRecord<byte[], byte[]> lastHandled, long end) {
            var transaction = session.sourceTransaction;
            transaction.beginTransaction();
            List<Future<RecordMetadata>> receipts = new ArrayList<>(acknowledgements.size());
            for (var ack : acknowledgements) {
                receipts.add(transaction.send(ack.record(config.confirmationTopic())));
            }
            for (var receipt : receipts) { await(receipt, end); }
            point(Stage.BEFORE_SOURCE_COMMIT, lastHandled);
            transaction.sendOffsetsToTransaction(progress, session.consumer.groupMetadata());
            transaction.commitTransaction();
            point(Stage.AFTER_SOURCE_COMMIT, lastHandled);
            copied += acknowledgements.size();
            var offsets = new HashMap<>(status.get().committedOffsets());
            progress.forEach((partition, offset) -> offsets.put(partition.partition(), offset.offset()));
            publish(State.RUNNING, session.sourceId, session.targetId, offsets, null);
        }

        private void requireSameLogIdentities(KafkaAccess source, KafkaAccess target, Session session,
                                              long end, boolean fullBusinessChecks) {
            var pendingSource = source.beginIdentity(config.topic(), fullBusinessChecks,
                    session.partitionCount, config.retentionMode());
            var pendingTarget = target.beginIdentity(config.topic(), fullBusinessChecks,
                    session.partitionCount, config.retentionMode());
            if (!session.sourceId.equals(pendingSource.finish(end))
                    || !session.targetId.equals(pendingTarget.finish(end))) {
                throw new GenerationChanged();
            }
        }
        private String directionName() {
            return side == 0 ? "A_TO_B" : "B_TO_A";
        }

        private void point(Stage stage, ConsumerRecord<byte[], byte[]> record) {
            hook.accept(new FaultPoint(stage, side, record.partition(), record.offset(), 1));
        }

        private final class Session implements AutoCloseable {
            private final LogIdentity sourceId;
            private final LogIdentity targetId;
            private final int partitionCount;
            private final KafkaConsumer<byte[], byte[]> consumer;
            private KafkaProducer<byte[], byte[]> targetProducer;
            private KafkaProducer<byte[], byte[]> sourceTransaction;
            private boolean pausedForRetry;
            Session(LogIdentity source, LogIdentity target, int partitionCount,
                    KafkaAccess sourceAccess, KafkaAccess targetAccess) {
                sourceId = source; targetId = target; this.partitionCount = partitionCount;
                var props = KafkaAccess.reader(sourceProperties, config.operationTimeout(),
                        config.maxBatchRecords(), config.maxEventBytes());
                props.put("group.id", config.groupId(source, target));
                consumer = new KafkaConsumer<>(props);
                reader = consumer;
                try {
                    var writer = KafkaAccess.writer(sourceProperties, config.operationTimeout(), config.maxEventBytes());
                    writer.put("transactional.id", config.transactionalId(source, target));
                    writer.put("transaction.timeout.ms", (int) Math.max(30_000, 4 * config.operationTimeout().toMillis()));
                    sourceTransaction = new KafkaProducer<>(writer);
                    sourceTransaction.initTransactions();
                    targetProducer = new KafkaProducer<>(KafkaAccess.writer(targetProperties,
                            config.operationTimeout(), config.maxEventBytes()));
                    consumer.subscribe(List.of(config.topic()), new ConsumerRebalanceListener() {
                        @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) {}
                        @Override public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                            requireSameLogIdentities(sourceAccess, targetAccess, Session.this,
                                    deadline(config.operationTimeout()), true);
                            var offsets = consumer.committed(java.util.Set.copyOf(partitions), config.operationTimeout());
                            var beginnings = consumer.beginningOffsets(partitions, config.operationTimeout());
                            var ends = consumer.endOffsets(partitions, config.operationTimeout());
                            var progress = new HashMap<Integer, Long>();
                            for (var partition : partitions) {
                                OffsetAndMetadata offset = offsets.get(partition);
                                long next = offset == null ? 0 : offset.offset();
                                long beginning = beginnings.get(partition);
                                boolean beginningOutOfBounds = (config.retentionMode() == RetentionMode.INFINITE)
                                        ? beginning != 0
                                        : next < beginning;
                                if (beginningOutOfBounds || next < 0 || next > ends.get(partition)) {
                                    throw new IllegalStateException("replication cursor outside retained log");
                                }
                                if (offset != null && next > 0 && offset.leaderEpoch().isEmpty()) {
                                    throw new IllegalStateException("replication cursor is missing leader epoch");
                                }
                                if (offset == null) { consumer.seek(partition, 0); }
                                else { consumer.seek(partition, offset); }
                                progress.put(partition.partition(), next);
                            }
                            publish(State.RUNNING, sourceId, targetId, progress, null);
                            if (pausedForRetry) { consumer.pause(partitions); }
                        }
                    });
                } catch (RuntimeException failure) { close(); throw failure; }
            }
            @Override public void close() {
                boolean interrupted = Thread.interrupted();
                try { consumer.close(org.apache.kafka.clients.consumer.CloseOptions.timeout(Duration.ofSeconds(1))); }
                catch (WakeupException | org.apache.kafka.common.errors.InterruptException ignored) { }
                finally {
                    try { if (targetProducer != null) { targetProducer.close(Duration.ZERO); } }
                    finally {
                        try { if (sourceTransaction != null) { sourceTransaction.close(Duration.ZERO); } }
                        finally {
                            reader = null;
                            if (interrupted) { Thread.currentThread().interrupt(); }
                        }
                    }
                }
            }
        }
    }
    private record PendingRecord(ConsumerRecord<byte[], byte[]> record, EventCodec.Identity identity,
                                 Future<RecordMetadata> future) {}
    private static final class GenerationChanged extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }
}
