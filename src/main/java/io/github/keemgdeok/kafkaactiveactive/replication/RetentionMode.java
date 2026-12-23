package io.github.keemgdeok.kafkaactiveactive.replication;

/**
 * Retention contract enforced on SDK business topics.
 *
 * <ul>
 *   <li>{@link #INFINITE} (default): requires {@code retention.ms=-1}, {@code retention.bytes=-1},
 *       and {@code beginningOffset == 0} across all partitions.</li>
 *   <li>{@link #FINITE_WINDOW} (experimental, ADR-0001; see the README for known limitations): allows {@code retention.ms > 0} (still requiring
 *       {@code cleanup.policy=delete} and {@code retention.bytes=-1}) and permits
 *       {@code beginningOffset > 0} strictly up to verified generation-scoped convergence watermarks
 *       or committed cursors.</li>
 * </ul>
 */
public enum RetentionMode {
    INFINITE,
    FINITE_WINDOW
}
