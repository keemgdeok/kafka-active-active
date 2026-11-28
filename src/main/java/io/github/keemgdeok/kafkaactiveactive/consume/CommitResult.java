package io.github.keemgdeok.kafkaactiveactive.consume;

import java.util.Set;

/**
 * Result of {@link ActiveKafkaConsumer#commit(ProcessedBatch)}.
 *
 * <p>{@link Status#CONFIRMED} means newly completed event IDs were committed locally and mirrored to
 * the peer completion ledger. {@link Status#LOCAL_ONLY} means local per-partition commits succeeded
 * while peer mirroring was unavailable or throttled. {@link Status#UNKNOWN} means a local partition
 * transaction failed or became uncertain; close and reopen the consumer on the same cluster.
 */
public record CommitResult(Status status, Set<String> locallyCompletedIds, Set<String> peerConfirmedIds) {
    public CommitResult {
        locallyCompletedIds = Set.copyOf(locallyCompletedIds);
        peerConfirmedIds = Set.copyOf(peerConfirmedIds);
    }
    public enum Status { CONFIRMED, LOCAL_ONLY, UNKNOWN }
}
