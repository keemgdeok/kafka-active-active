# ADR-0003: Detect Lost Log Tails with Leader Epochs

- **Status:** Accepted
- **Date:** 2026-12-24 (`v0.5.2`)

## Context

Kafka acknowledges a write before it is flushed to disk. With replication factor 1 there is no other replica to recover from, so a power failure can remove the end of an acknowledged log. After the restart, new events take the same offsets.

The SDK stores positions that outlive a broker restart. Replication progress was already checked with leader epochs. Consumer group offsets, and the repair watermarks used in finite-retention mode, were used by offset alone through `v0.5.1`. Tests that truncated a real broker's log showed two silent failures:

- A consumer resumed from its stored offset and never delivered the new events below it.
- A finite-retention repair started from its watermark and reported success while the two logs held different events.

Kafka increases a partition's leader epoch when the broker restarts, and it can report where each epoch ended.

## Decision

Store the leader epoch with these positions too, and let the Kafka client validate it before the position is used.

- **Consumer:** commits offsets with the leader epoch and resumes with it. If the position was lost, `poll()` throws `LogTruncationException`. It does not rewind by itself.
- **Repair:** if either side lost events below a watermark, that partition is compared from offset 0 on both sides.
- **Switching in finite-retention mode:** a target group offset from a lost tail is ignored, and consumption starts at the beginning of the retained log.

## Alternatives

- **Rewind the consumer automatically.** Kafka can report the offset where the logs diverged, but the lost events may exist only on the other Kafka. Continuing would hide that repair is needed.
- **Flush every write (`flush.messages=1`).** This narrows the loss window, but lowers throughput and does not help when the storage itself loses data. Operators can still set it.
- **Compare only the end offset.** This misses the loss once new events grow past the stored position.

## Consequences

- A lost tail becomes an error or a full comparison instead of silently missing events.
- An operator must recover a stopped consumer with `GroupTransition`, which repairs both logs and filters completed events by ID.
- A full comparison fails with `LOG_CHANGED` if retention has already deleted the start of the partition. The SDK cannot repair that case.
- Offsets committed by `v0.5.1` or earlier have no epoch and are not checked until the next commit on that partition. Existing watermarks already contain the epoch.
- An event whose only copy was in the lost tail cannot be restored. See [ADR-0002](0002-accept-single-copy-publishes.md).
