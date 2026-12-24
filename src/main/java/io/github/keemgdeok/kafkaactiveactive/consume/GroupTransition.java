package io.github.keemgdeok.kafkaactiveactive.consume;

import java.util.Map;
import java.util.Objects;
import java.util.function.BooleanSupplier;

import io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess;
import io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairConfig;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairReport;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairService;

/**
 * Manual consumer-group switch from a source Kafka cluster to a target Kafka cluster.
 *
 * <p>Callers must stop all source consumer processes and keep them stopped before calling
 * {@link #prepare()}. Preparation verifies process shutdown via the supplied probe, checks that the
 * group is empty on both clusters, runs bounded data repair and completion-history reconciliation,
 * and returns a single-use {@link Prepared} handle whose {@link Prepared#startTarget()} re-verifies
 * log boundaries, positions target input offsets (offset 0 in default infinite-history mode, or
 * bounded per-partition resume offsets in finite-retention mode), and opens the target
 * {@link ActiveKafkaConsumer}.
 */
public final class GroupTransition {
    private final ConsumerSettings settings;
    private final Map<String, Object> sourceProperties;
    private final Map<String, Object> targetProperties;
    private final BooleanSupplier sourceProcessesStopped;
    private final SdkMetricsListener metrics;

    public GroupTransition(ConsumerSettings settings, Map<String, Object> sourceProperties,
                           Map<String, Object> targetProperties, BooleanSupplier sourceProcessesStopped) {
        this(settings, sourceProperties, targetProperties, sourceProcessesStopped, SdkMetricsListener.NOOP);
    }

    public GroupTransition(ConsumerSettings settings, Map<String, Object> sourceProperties,
                           Map<String, Object> targetProperties, BooleanSupplier sourceProcessesStopped,
                           SdkMetricsListener metrics) {
        this.settings = Objects.requireNonNull(settings, "settings");
        KafkaAccess.requireIndependentBootstraps(sourceProperties, targetProperties);
        KafkaAccess.writer(sourceProperties, settings.operationTimeout(), settings.maxEventBytes());
        KafkaAccess.writer(targetProperties, settings.operationTimeout(), settings.maxEventBytes());
        this.sourceProperties = Map.copyOf(sourceProperties);
        this.targetProperties = Map.copyOf(targetProperties);
        this.sourceProcessesStopped = Objects.requireNonNull(sourceProcessesStopped, "sourceProcessesStopped");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    public Prepared prepare() {
        requireProcessStop();
        try (var source = new CompletionLedger(settings, sourceProperties);
             var target = new CompletionLedger(settings, targetProperties)) {
            requireStoppedGroups(source, target);
        }
        RepairReport data;
        try (var repair = new RepairService(repairConfig(settings), sourceProperties, targetProperties, metrics)) {
            data = repair.runOnce();
        }
        var completions = new CompletionReplicator(settings, sourceProperties, targetProperties).runOnce();
        try (var source = new CompletionLedger(settings, sourceProperties);
             var target = new CompletionLedger(settings, targetProperties)) {
            requireStoppedGroups(source, target);
            var sourceBoundary = source.snapshot();
            var targetBoundary = target.snapshot();
            if (!data.clusterA().clusterId().equals(sourceBoundary.clusterId())
                    || !data.clusterB().clusterId().equals(targetBoundary.clusterId())
                    || !data.clusterA().topicId().equals(source.businessTopicId())
                    || !data.clusterB().topicId().equals(target.businessTopicId())
                    || !completions.topicIdA().equals(sourceBoundary.topicId())
                    || !completions.topicIdB().equals(targetBoundary.topicId())) {
                throw new IllegalStateException("log identities changed during transition preparation");
            }
            var targetResumeOffsets = target.safeResumeOffsets(targetBoundary, data.clusterB());
            return new Prepared(data, completions, sourceBoundary, targetBoundary, targetResumeOffsets);
        }
    }

    /** Repair indexes every event in the log, not only completed ones, so lower consumer limits do not lower its own. */
    static RepairConfig repairConfig(ConsumerSettings settings) {
        var defaults = RepairConfig.defaults(settings.topic());
        return new RepairConfig(defaults.topic(), defaults.runTimeout(), defaults.interval(),
                Math.max(defaults.maxIndexEntries(), settings.maxCompletedEntries()),
                Math.max(defaults.maxIndexBytes(), settings.maxCompletedBytes()),
                settings.maxEventBytes(), settings.retentionMode());
    }

    private void requireProcessStop() {
        if (!sourceProcessesStopped.getAsBoolean()) {
            throw new IllegalStateException("source consumer process/deployment stop is not confirmed");
        }
    }
    private void requireStoppedGroups(CompletionLedger source, CompletionLedger target) {
        requireProcessStop();
        source.requireGroupStopped();
        target.requireGroupStopped();
    }

    public final class Prepared {
        private final RepairReport data;
        private final CompletionReplicator.Report completions;
        private final CompletionLedger.Snapshot sourceBoundary;
        private final CompletionLedger.Snapshot targetBoundary;
        private final Map<Integer, Long> targetResumeOffsets;
        private boolean used;
        private Prepared(RepairReport data, CompletionReplicator.Report completions,
                         CompletionLedger.Snapshot sourceBoundary, CompletionLedger.Snapshot targetBoundary,
                         Map<Integer, Long> targetResumeOffsets) {
            this.data = data;
            this.completions = completions;
            this.sourceBoundary = sourceBoundary;
            this.targetBoundary = targetBoundary;
            this.targetResumeOffsets = Map.copyOf(targetResumeOffsets);
        }
        public RepairReport dataReport() { return data; }
        public CompletionReplicator.Report completionReport() { return completions; }
        public Map<Integer, Long> targetResumeOffsets() { return targetResumeOffsets; }

        public synchronized ActiveKafkaConsumer startTarget() {
            if (used) { throw new IllegalStateException("transition preparation was already used"); }
            used = true;
            requireProcessStop();
            try (var source = new CompletionLedger(settings, sourceProperties);
                 var target = new CompletionLedger(settings, targetProperties)) {
                requireStoppedGroups(source, target);
                source.verify(sourceBoundary);
                target.verify(targetBoundary);
                source.verifyBusinessBoundary(data.clusterA());
                target.verifyBusinessBoundary(data.clusterB());
                if (!source.snapshot().end().equals(sourceBoundary.end())
                        || !target.snapshot().end().equals(targetBoundary.end())
                        || !source.businessTopicId().equals(data.clusterA().topicId())
                        || !target.businessTopicId().equals(data.clusterB().topicId())
                        || !target.safeResumeOffsets(targetBoundary, data.clusterB()).equals(targetResumeOffsets)) {
                    throw new IllegalStateException("prepared completion/data boundary changed; prepare again");
                }
                target.positionInputOffsets(targetBoundary, targetResumeOffsets);
            }
            requireProcessStop();
            return new ActiveKafkaConsumer(settings, targetProperties, sourceProperties, metrics);
        }
    }
}
