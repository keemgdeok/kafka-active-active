package io.github.keemgdeok.kafkaactiveactive.metrics;

import java.time.Duration;

import io.github.keemgdeok.kafkaactiveactive.consume.CommitResult;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishResult;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairException;
import io.github.keemgdeok.kafkaactiveactive.repair.RepairReport;

/**
 * Zero-dependency operational metrics and lifecycle hook SPI for SDK components.
 *
 * <p>All methods have no-op defaults so callers can override only the signals they need.
 * Implementations should be fast and non-blocking; any runtime exception thrown by a callback
 * is caught and logged so user metrics failures cannot corrupt SDK state.
 */
public interface SdkMetricsListener {
    /** Shared no-op listener. */
    SdkMetricsListener NOOP = new SdkMetricsListener() {};

    /** Called when a publish request reaches a terminal {@link PublishResult}. */
    default void onPublishCompleted(String topic, PublishResult result, Duration latency) {}

    /** Called when a streaming replication direction commits a batch of replicated RAW records. */
    default void onReplicationBatch(String topic, String direction, int replicatedRecords, Duration duration) {}

    /** Called when a streaming replication direction encounters a retryable or fatal failure. */
    default void onReplicationFailure(String topic, String direction, String failure, boolean fatal) {}

    /** Called when a bounded repair run finishes successfully. */
    default void onRepairCompleted(String topic, RepairReport report, Duration duration) {}

    /** Called when a bounded repair run fails. */
    default void onRepairFailed(String topic, RepairException.Reason reason, String message, Duration duration) {}

    /** Called when an active consumer finishes replaying completion history on partition assignment. */
    default void onCompletionReplay(String topic, String groupId, int completedIds, Duration duration) {}

    /** Called when an active consumer completes a synchronous {@code commit} call. */
    default void onConsumerCommit(String topic, String groupId, CommitResult result, Duration duration) {}
}
