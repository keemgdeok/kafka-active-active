# ADR-0002: Accept a Publish Confirmed on Only One Kafka

- **Status:** Accepted
- **Date:** 2026-12-24 (records a decision in effect since `v0.1.0`)

## Context

The SDK runs on two independent single-node Kafkas. There is no third machine to form a quorum. When one Kafka is down, a publisher can either refuse new events until both copies can be stored, or accept events that exist in only one place for a while.

The two Kafkas share no transaction, so no response can prove that a write reached both sides or neither.

## Decision

Each event is written to one Kafka: even partitions prefer A and odd partitions prefer B. `ReplicationService` copies it to the same partition on the other side. If the preferred side fails or does not acknowledge in time, the publisher tries the other side once.

One storage ACK is a successful publish. The result states what was confirmed:

| Result | Evidence |
|---|---|
| `CONFIRMED` | Storage ACKs from both Kafkas |
| `ACCEPTED_DEGRADED` | A storage ACK from one Kafka |
| `UNKNOWN` | No ACK. The event may still be stored |
| `REJECTED` | Refused before any write attempt |

A result never changes after it is returned, even if replication completes later.

To confirm the second copy, `ReplicationService` writes the peer's ACK to an internal topic on the source Kafka, in the same transaction as its own progress. The publisher reads that topic.

## Alternatives

- **Accept only when both copies are stored.** No acknowledged event would depend on a single disk, but losing either Kafka would stop all publishing. Running two Kafkas would then lower availability.
- **Write to both Kafkas from the publisher.** This needs no replication in normal operation. But every partial failure leaves the publisher responsible for the missing copy, and that duty is lost if its process stops.
- **Three-node KRaft cluster.** This is the better choice when a third machine exists. It was not available here.

## Consequences

- Publishing continues on the surviving Kafka for all partitions while the other is down.
- An `ACCEPTED_DEGRADED` event is lost if its only copy is lost before replication or repair.
- Callers must handle four results and retry `UNKNOWN` with the same event ID, key, and payload.
- A retry, a fallback, or a crash between the peer write and the source transaction can store an event twice. Consumers filter duplicates by event ID.
- Events with the same key can change order during a failure or recovery.
- `CONFIRMED` requires a running `ReplicationService`. Without it, publishes return `ACCEPTED_DEGRADED`.
