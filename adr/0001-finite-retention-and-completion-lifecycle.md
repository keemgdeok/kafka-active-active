# ADR-0001: Finite-Retention Incremental Repair and Completion History Lifecycle

- **Status:** Accepted
- **Date:** 2026-12-17
- **Issue:** [#32](https://github.com/keemgdeok/kafka-active-active/issues/32)
- **Follow-up Implementation Issues:** [#42](https://github.com/keemgdeok/kafka-active-active/issues/42), [#43](https://github.com/keemgdeok/kafka-active-active/issues/43), [#44](https://github.com/keemgdeok/kafka-active-active/issues/44) (`v0.5.0`)

---

## 1. Context

`kafka-active-active` targets **strictly two independent single-node Kafka deployments (`RF=1` each)** with no third failure domain, no external coordinator, and no external database.

Through `v0.3.0`, the SDK enforces two hard long-running limits to keep correctness proofs simple and fail-closed:

1. **Infinite business-topic retention (`cleanup.policy=delete`, `retention.ms=-1`, `retention.bytes=-1`, `beginningOffset == 0`):**
   - `KafkaAccess`, `ReplicationService`, `RepairService`, `ActiveKafkaConsumer`, and `GroupTransition` all fail closed if `beginningOffset != 0` on any partition.
   - Every `RepairService.runOnce()` scans both clusters from offset `0` to the captured finite boundary.
   - `GroupTransition.Prepared.startTarget()` unconditionally resets target consumer-group offsets to `0` on every partition.
2. **Bounded cumulative completion and repair indexes (`1,000,000` unique IDs / `256 MiB` estimated JVM heap):**
   - `RepairIndex`, `CompletedIndex`, and `CompletionReplicator.MergedIndex` retain every historical event ID in heap.
   - `CompletionLedger` rejects tombstones on the compacted completion topic (`__kaa_completed_<hash>`).
   - At a steady rate of 100 events/sec, a topic reaches 1,000,000 cumulative events in under 3 hours, after which `RepairService`, `ActiveKafkaConsumer`, and `GroupTransition` fail closed permanently.

To support long-running (24/7) topics on two single-node Kafka deployments without violating the zero-external-dependency architecture, we must define how finite Kafka retention, incremental repair, completion history expiry, and failover offset positioning interact — and state the exact boundaries where guarantees change.

---

## 2. Decision

We adopt **Option A: Pure Kafka Finite Retention with Generation-Scoped Incremental Repair Watermarks and a Bounded Completion Deduplication Window**, introduced as an **opt-in retention mode** (`v0.5.0`) while preserving `v0.3.x` infinite-history semantics as the default.

### 2.1 Core Architectural Pillars

1. **Generation-Scoped Convergence Watermarks (Incremental Repair — [#42](https://github.com/keemgdeok/kafka-active-active/issues/42)):**
   - Persist verified repair convergence watermarks in an internal compacted Kafka topic per business topic:
     - Name: `__kaa_repair_watermark_<sha256(topic)>`
     - Topology: `RF=1`, same even partition count (`2..256`) as the business topic, `cleanup.policy=compact`, `retention.ms=-1`, `retention.bytes=-1`.
   - Record key: `(sourceClusterId, sourceTopicId, targetClusterId, targetTopicId, partition)` encoded deterministically so watermarks are strictly isolated to a specific `(LogIdentity A, LogIdentity B)` pair.
   - Record value (versioned): `(version=1, verifiedSourceEndExclusive, verifiedTargetEndExclusive, sourceLeaderEpoch, targetLeaderEpoch, verifiedAtEpochMillis)`.
   - After `RepairService.runOnce()` finishes copying missing events and re-verifying both boundaries (`boundaryA`, `boundaryB`), it writes the new watermark for each partition to both clusters (best-effort peer write, required local write; the conservative minimum across readable watermarks is used on the next run).
   - On subsequent runs in finite-retention mode:
     - Let `W_p` be the highest verified `end` offset (exclusive) for partition `p` under the exact current `(LogIdentity A, LogIdentity B)` pair (`W_p = 0` if no watermark exists yet for this pair).
     - `RepairService` scans only `[W_p, boundaryEnd_p)` instead of `[0, boundaryEnd_p)`.
     - Kafka retention may advance `beginningOffset_p > 0` **if and only if** `beginningOffset_p <= W_p`.
     - If `beginningOffset_p > W_p`, unverified history may have been evicted before convergence; `RepairService` **fails closed** with `RepairException.Reason.LOG_CHANGED`.

2. **Finite Completion Deduplication Window via Explicit Tombstones ([#43](https://github.com/keemgdeok/kafka-active-active/issues/43)):**
   - Introduce a `v2` completion marker encoding on `__kaa_completed_<hash>` carrying `(version=2, partition, completedAtEpochMillis, sha256(key, payload))`, keeping full backward-compatible reads of `v1` markers (which are treated as non-expirable until superseded or migrated).
   - Add an opt-in `dedupWindow` (`Duration`) configuration on `ConsumerSettings`:
     - **Mandatory configuration invariant:**
       $$\text{dedupWindow} \ge \text{businessTopic.retention.ms} + \text{clockSkewBuffer}$$
       (with a conservative minimum buffer, e.g. 5 minutes, verified against both clusters' topic `retention.ms` configs via `Admin.describeConfigs`).
     - Why this direction of inequality is mandatory: if a business record can still exist on either broker (`age <= retention.ms`), its completion marker **must not** be expired yet; otherwise a failover replay could redeliver an already-completed event.
   - When `dedupWindow` is configured:
     - `CompletionReplicator` (and an explicit maintenance sweep when the group is stopped, or background compaction sweep) emits Kafka tombstones (`key = eventId`, `value = null`) strictly for markers with `completedAtEpochMillis < now - dedupWindow` **and** after verifying that the business topic's `retention.ms` is finite (`> 0`) and satisfies the window invariant.
     - `CompletionMarker.decode` ignores tombstones **only** when finite-window mode is explicitly enabled; default infinite-history mode continues to fail closed on any tombstone.
   - Result: both Kafka's compacted completion topic and JVM `CompletedIndex` heap stay bounded to the active `dedupWindow` (typically hours/days of traffic rather than infinite cumulative history).

3. **Watermark-Bounded Failover Offsets in `GroupTransition` ([#44](https://github.com/keemgdeok/kafka-active-active/issues/44)):**
   - In default infinite-history mode, `GroupTransition.Prepared.startTarget()` continues to reset target consumer offsets to `0` on every partition.
   - In finite-retention mode, resetting to `0` is both invalid (when `beginningOffset > 0`) and slow (O(total history)).
   - Instead, `GroupTransition.prepare()` computes a safe per-partition resume offset on the target cluster:
     - Capture the target cluster's `beginningOffset_p` and `endOffset_p` alongside the verified repair watermark `W_p` and the source group's committed offsets / completion boundary.
     - Set the target group's starting offset on partition `p` to `targetBeginningOffset_p` (or a strictly proven converged prefix offset whose events are all guaranteed either completed or older than `dedupWindow`), while verifying that no uncompleted event in `[targetBeginningOffset_p, endOffset_p)` is skipped.
     - On `startTarget()`, `ActiveKafkaConsumer` replays only live (non-tombstoned) completion markers within `dedupWindow`, filters already-completed IDs in `[resumeOffset_p, endOffset_p)`, and resumes normal delivery.

---

## 3. Alternatives Considered

### Option B: Pluggable Local State Store SPI (e.g., RocksDB Off-Heap/Disk Backend) — **Rejected**

We considered introducing a `CompletedStore` SPI with a default in-memory map and an optional RocksDB backend to break through the 1,000,000-entry / 256 MiB JVM heap wall.

Why Option B was rejected as the primary solution:
1. **Does not solve broker disk exhaustion:** Even with RocksDB on consumers, `retention.ms=-1` and `beginningOffset == 0` still cause unbounded disk growth on both Kafka brokers and O(total-history) scans on every repair run.
2. **Does not solve cold-start / container replacement rebuild time:** In containerized deployments (Kubernetes, ECS, Nomad), replacing a consumer pod loses ephemeral local disk state and still requires replaying the entire unbounded completion topic from Kafka.
3. **Erodes the core 2-broker value proposition:** Adding durable local state (persistent volumes, backup/restore, RocksDB native JNI dependencies, disk corruption recovery) introduces a stateful operational tier that contradicts the SDK's zero-external-state design.

*Note:* If future workloads require >1,000,000 unique events *inside* a single finite `dedupWindow`, a lightweight off-heap `CompletedStore` SPI can still be layered orthogonally on top of Option A without changing the Kafka wire protocol.

### Option C: External Shared Metadata Store (PostgreSQL / Redis / ZooKeeper) — **Rejected**

Introducing an external shared store violates the fundamental scope of `kafka-active-active`: if a third highly-available failure domain exists, operators should run a 3-node native KRaft Kafka cluster (or a 3rd KRaft voter) rather than application-level active-active SDK routing.

---

## 4. New Invariants and Failure Modes

| Failure Mode / Condition | Behavior in Finite-Retention Mode | Rationale |
|---|---|---|
| `beginningOffset_p > verifiedWatermark_p` on either cluster | **Fail closed** (`RepairException.Reason.LOG_CHANGED` / `ActiveKafkaConsumer` fatal) | Unverified records may have been deleted by Kafka retention before convergence; silent continuation risks undetected data loss. |
| `businessTopic.retention.ms == -1` while `dedupWindow` is set | **Fail closed** (`IllegalArgumentException` / `INVALID_TOPOLOGY`) | Infinite business retention with finite completion dedup would allow failover replay of completed events whose markers already expired. |
| `dedupWindow < businessTopic.retention.ms + clockSkewBuffer` | **Fail closed** (`IllegalArgumentException` / `INVALID_TOPOLOGY`) | Guarantees completion markers outlive every physical record retained on either broker. |
| Cluster or topic recreated (`LogIdentity` changes) | **Watermark ignored (treated as `0`)**, full scan from `beginningOffset == 0` required on the recreated side | Old offset watermarks cannot apply to a new topic generation (`topicId` or `clusterId`). |
| Leader epoch regression or unexpected change during run | **Fail closed** (`LOG_CHANGED`) | Preserves existing truncation/divergence detection. |
| Crash after emitting some tombstones during expiry sweep | **Safe & idempotent** | Tombstoning is idempotent per `eventId`; remaining expired markers are tombstoned on the next sweep. |
| Unexpected tombstone in default infinite-history mode | **Fail closed** (`IllegalStateException`) | Existing `v0.3.x` contract remains unchanged unless finite-window mode is explicitly opted into. |
| Clock skew between consumer hosts when computing expiry | Mitigated by `clockSkewBuffer` + conservative `min(brokerTime, localTime)` or broker log append timestamp (`record.timestamp()` on `LOG_APPEND_TIME` / completion record `CREATE_TIME` + buffer) | Prevents premature marker expiry due to single-host clock drift. |

---

## 5. Explicit Non-Goals and Relaxed Guarantees

When operators explicitly opt into finite-retention mode:

1. **Duplicate suppression is bounded to `dedupWindow`:** If a producer retries an `eventId` after both the original record has aged past `retention.ms` *and* its completion marker has been tombstoned past `dedupWindow`, the SDK treats it as a new event.
2. **Full-history disaster recovery is bounded to `retention.ms`:** If one broker is permanently lost and replaced after being down longer than `retention.ms`, only the currently retained window on the surviving broker can be restored.
3. **Byte-based retention (`retention.bytes > 0`) remains unsupported in the initial `v0.5.0` rollout:** Because byte-based eviction is not time-bounded, `dedupWindow >= retention.ms` cannot be enforced against arbitrary `retention.bytes` truncation; `retention.bytes=-1` remains required until a byte-safe watermark eviction protocol is designed.
4. **No automatic consumer promotion or split-brain arbitration:** Remains out of scope for the 2-broker `RF=1` topology.

---

## 6. Follow-up Implementation Plan (`v0.5.0`)

Implementation is split into three independently verifiable issues under Milestone `v0.5.0 — Finite-Retention & Incremental Recovery`:

1. **[#42](https://github.com/keemgdeok/kafka-active-active/issues/42)** — Generation-scoped convergence watermarks (`__kaa_repair_watermark_<hash>`) and incremental `RepairService` scanning with fail-closed `beginningOffset <= W_p` enforcement.
2. **[#43](https://github.com/keemgdeok/kafka-active-active/issues/43)** — `v2` timestamped completion markers, opt-in `dedupWindow` validation (`dedupWindow >= retention.ms + buffer`), and explicit tombstone expiry on `__kaa_completed_<hash>`.
3. **[#44](https://github.com/keemgdeok/kafka-active-active/issues/44)** — Watermark-bounded target offset calculation in `GroupTransition` replacing unconditional offset-0 reset for finite-retention groups.
