# kafka-active-active

[![CI](https://github.com/keemgdeok/kafka-active-active/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/keemgdeok/kafka-active-active/actions/workflows/ci.yml) [![Java 21](https://img.shields.io/badge/Java-21-007396?logo=openjdk&logoColor=white)](https://adoptium.net/temurin/releases/?version=21)

[English](README.md) | [한국어](README.ko.md)

A Java 21 SDK for environments that can only run two Kafka nodes. Joined into one KRaft cluster, two nodes lose quorum as soon as either one stops. This SDK keeps them as two independent single-node deployments (`RF=1` each) and handles replication and failover between them.

Events are routed to A or B by key and replicated to the same partition on the other side. If one side stops, writes go to the other. When you switch a consumer group between them, events it already completed are skipped.

[Quick start](#quick-start) · [How it works](#how-it-works) · [Java usage](#java-usage) · [Delivery guarantees](#delivery-guarantees)

## Quick start

JDK 21, Docker Compose v2, Bash, Python 3. Local ports `19092` and `29092`.

```bash
git clone https://github.com/keemgdeok/kafka-active-active.git
cd kafka-active-active
scripts/demo.sh 12 0
```

The demo stops A while B handles writes and reads. After A recovers, the demo repairs data and completion history, switches the group to A, and removes its containers and volumes on exit.

In `build/reports/demo/events.jsonl`, both `audit` entries should show `unique_events=12` and `missing=0`. The `success` entry should show `completed_redeliveries=0`.

![Animated terminal run of scripts/demo.sh 12 0 showing normal routing, Kafka A outage fallback, recovery, GroupTransition, and zero-loss audit](assets/demo-terminal.svg)

<details>
<summary>Sample <code>events.jsonl</code> excerpt (v0.5.0)</summary>

```json
{"time":"2026-12-18T15:15:37.001805Z","type":"start","topic":"kaa-demo-025a0b55-72f6-43bd-813e-7a69585db000","seed":0,"cluster_a":"QaH9lFnjS0m1L8o7Yp3Wbg","cluster_b":"PbK8mGojT1n2M9p8Zq4Xch"}
{"time":"2026-12-18T15:15:41.823035Z","type":"publish","id":"seed-0-event-1","partition":0,"status":"CONFIRMED","a_evidence":"DIRECT_RAW_ACK","b_evidence":"REPLICATION_ACK","a_offset":1,"b_offset":1}
{"time":"2026-12-18T15:15:41.941114Z","type":"consumer_commit","local_ids":2,"status":"CONFIRMED"}
{"time":"2026-12-18T15:15:43.210955Z","type":"fault","action":"process_stop","cluster":"A"}
{"time":"2026-12-18T15:15:45.215798Z","type":"publish","id":"seed-0-event-4","partition":0,"status":"ACCEPTED_DEGRADED","a_evidence":"NONE","b_evidence":"DIRECT_RAW_ACK","a_offset":"unconfirmed","b_offset":4}
{"time":"2026-12-18T15:15:49.061314Z","type":"consumer_commit","local_ids":2,"status":"LOCAL_ONLY"}
{"time":"2026-12-18T15:15:55.970665Z","type":"recovery","action":"broker_started","cluster":"A"}
{"time":"2026-12-18T15:15:56.941644Z","type":"publish","id":"seed-0-event-8","partition":1,"status":"CONFIRMED","a_evidence":"REPLICATION_ACK","b_evidence":"DIRECT_RAW_ACK","a_offset":3,"b_offset":3}
{"time":"2026-12-18T15:16:02.999339Z","type":"repair","copied_to_a":0,"completion_copies_to_a":4}
{"time":"2026-12-18T15:16:07.293115Z","type":"transition","target":"A","filtered_records":12,"handler_calls":0}
{"time":"2026-12-18T15:16:08.331379Z","type":"audit","cluster":"B","unique_events":12,"physical_records":12,"missing":0,"payload_conflicts":0,"records_by_kind_partition":"{REPLICA.P0=5, RAW.P1=6, RAW.P0=1}"}
{"time":"2026-12-18T15:16:08.872829Z","type":"audit","cluster":"A","unique_events":12,"physical_records":12,"missing":0,"payload_conflicts":0,"records_by_kind_partition":"{REPLICA.P1=6, REPLICA.P0=1, RAW.P0=5}"}
{"time":"2026-12-18T15:16:08.874206Z","type":"success","accepted_events":12,"handler_calls":12,"completed_redeliveries":0}
```

</details>

## How it works

If you can run three or more brokers, or place one more controller at a third site, use a KRaft cluster instead.

| Environment | Recommended setup |
|---|---|
| 1 node | A single Kafka broker, without this SDK |
| 3+ nodes, or 2 brokers and a controller at a third site | A KRaft cluster |
| 2 nodes and no third site | Two independent single-node Kafkas connected with this SDK |

Each deployment has one broker, so every topic has a replication factor of 1. Publishing and consuming can continue when one side stops, but an event is lost for good if its disk fails before the event is replicated.

![RAW routing to A.P0 and B.P1, replication between Kafka A and B, active consumption from A, and a dashed consumer path from B after a manual switch](assets/kafka-routing-consumer-switch.svg)

Even partitions are written to A first and odd partitions to B. If that write fails or its ACK is late, the SDK tries the same partition on the other Kafka once. While one side is unresponsive, new events go straight to the other. One event per publish timeout (5 seconds by default) still goes to the unresponsive side to check whether it is back.

A consumer group reads all partitions from one Kafka at a time.

Not supported:

- Automatic consumer failover
- Transactions across the two Kafkas
- Per-key ordering during faults
- Recovery after the only remaining copy is lost
- Exactly-once writes to external systems

## Java usage

With `mavenCentral()` in your Gradle repositories, add the SDK dependency.

```kotlin
implementation("io.github.keemgdeok:kafka-active-active:0.5.2")
```

`a` and `b` hold the Kafka connection settings. `topic` is the shared topic name.

```java
var publisher = RoutedKafkaPublisher.open(PublishConfig.defaults(topic), a, b);

var resultStage = publisher.send(new Event(eventId, key, payloadBytes));
```

Pass the serialized payload as `byte[]`, handle the [publish result](#delivery-guarantees), and close the publisher at shutdown. Run one `ReplicationService` per topic and Kafka pair.

| Input | Requirement |
|---|---|
| Connections | Separate `bootstrap.servers` maps and authentication settings for A and B |
| Event topic | New SDK-only topic with the same name and matching even partition count (`2..256`, e.g. 2 or 4) on both sides, replication factor 1, history retained from offset 0 |
| Retention | Default (`RetentionMode.INFINITE`): `cleanup.policy=delete`, `retention.ms=-1`, `retention.bytes=-1`. Experimental finite mode (`RetentionMode.FINITE_WINDOW` + `ConsumerSettings.withDedupWindow(Duration)`): `cleanup.policy=delete`, `retention.ms > 0`, `retention.bytes=-1`, with `dedupWindow >= retention.ms + clockSkewBuffer`. See [known limitations](#finite-retention-limitations) |
| Event size | Default `maxEventBytes` is 900,000 bytes for the UTF-8 event ID, UTF-8 key, and payload combined. Use the same value for the publisher, replication, consumer, and repair. |

A record without SDK headers, or one larger than the size limit, can stop replication out of the Kafka that holds it. The connecting account needs access to the event and internal topics, group offsets, and transactional IDs. [Compose configuration](infra/compose.yaml)

### Producer example

Start both brokers and create `events` on each.

```bash
docker compose -f infra/compose.yaml up -d --wait kafka-a kafka-b
docker compose -f infra/compose.yaml run --rm init-topics
```

Run the two commands in separate terminals. The first process owns replication.

```bash
KAA_REPLICATION_ENABLED=true ./gradlew --no-daemon runProducerExample

KAA_REPLICATION_ENABLED=false ./gradlew --no-daemon runProducerExample
```

Paste a tab-separated event into either terminal. Use a distinct ID for each new event.

```text
order-002	customer-42	hello
```

`replication=true` shows the configured role. `ReplicationService.status()` reports both directions. End input with Ctrl+D and wait for the owner to exit before starting its replacement. [Producer example](demo/src/main/java/io/github/keemgdeok/kafkaactiveactive/demo/ProducerExample.java)

<details>
<summary>Java example with publishing, replication, and consumption</summary>

Create `sdk-example` alongside this repository. Add `sdk-example/settings.gradle.kts`.

```kotlin
rootProject.name = "sdk-example"
```

Add `sdk-example/build.gradle.kts`.

```kotlin
plugins { application }
repositories { mavenCentral() }
java { toolchain.languageVersion.set(JavaLanguageVersion.of(21)) }
dependencies { implementation("io.github.keemgdeok:kafka-active-active:0.5.2") }
application { mainClass.set("Example") }
```

End both producer examples before starting this example. Save it as `sdk-example/src/main/java/Example.java`.

```java
import io.github.keemgdeok.kafkaactiveactive.consume.ActiveKafkaConsumer;
import io.github.keemgdeok.kafkaactiveactive.consume.CommitResult;
import io.github.keemgdeok.kafkaactiveactive.consume.ConsumerSettings;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishConfig;
import io.github.keemgdeok.kafkaactiveactive.publish.RoutedKafkaPublisher;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationConfig;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationService;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

public class Example {
    public static void main(String[] args) {
        var a = Map.<String, Object>of("bootstrap.servers", "localhost:19092");
        var b = Map.<String, Object>of("bootstrap.servers", "localhost:29092");
        String topic = "events";
        var settings = ConsumerSettings.defaults(topic, "example-group");
        var event = new Event("order-001", "customer-42",
                "hello".getBytes(StandardCharsets.UTF_8));

        try (var replication = new ReplicationService(ReplicationConfig.defaults(topic), a, b);
             var publisher = RoutedKafkaPublisher.open(PublishConfig.defaults(topic), a, b);
             var consumer = new ActiveKafkaConsumer(settings, a, b)) {
            replication.start();
            var published = publisher.send(event).toCompletableFuture().join();
            System.out.println(published.status());
            if (!published.successful()) {
                throw new IllegalStateException("Publish " + published.status() + ": " + published.reason());
            }

            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (System.nanoTime() < deadline) {
                var batch = consumer.poll(Duration.ofMillis(250));
                if (batch.isEmpty()) continue;
                for (var delivery : batch.records()) {
                    System.out.println(delivery.event().eventId());
                }
                var committed = consumer.commit(batch.processed());
                System.out.println(committed.status());
                if (committed.status() == CommitResult.Status.UNKNOWN) {
                    throw new IllegalStateException("Close and reopen the consumer to replay completion history");
                }
            }
        }
    }
}
```

Run from the repository root.

```bash
./gradlew --no-daemon -p ../sdk-example run
```

On a fresh topic, the first run prints `order-001`. The next run filters that ID. Create, poll, commit, and close each consumer on the same thread. `commit()` does its Kafka I/O on that thread and returns `CommitResult` directly.

</details>

After the examples exit, stop the brokers. The volumes are retained.

```bash
docker compose -f infra/compose.yaml down
```

## Delivery guarantees

| Publish result | Meaning |
|---|---|
| `CONFIRMED` | Confirmed on both Kafkas |
| `ACCEPTED_DEGRADED` | Confirmed on one side only. If that copy is lost before replication, so is the event |
| `UNKNOWN` | Could not confirm storage. The event may already be stored |
| `REJECTED` | Rejected before a write attempt |

Retry `UNKNOWN` with the same ID, key, and payload. Resolve the cause of `REJECTED` before retrying.

Never reuse an event ID for different content. The publisher does not check for this, so both events can return `CONFIRMED`. The consumer, repair, and switching then stop at the second one and cannot get past it. The exception gives its event ID, partition, and offset. The SDK cannot skip or remove such a record, so recovery means moving to a new topic.

`commit()` returns a [CommitResult](src/main/java/io/github/keemgdeok/kafkaactiveactive/consume/CommitResult.java). `CONFIRMED` means the completion history was confirmed on both sides, and `LOCAL_ONLY` means it was confirmed only on the Kafka being read. On `UNKNOWN`, close the consumer and reopen the same group on the same Kafka.

The consumer holds the whole completion history in memory, in the default mode too. At `maxCompletedEntries` (1,000,000 by default) or `maxCompletedBytes`, `commit()` throws. Raise both limits, and the heap, before the topic reaches them.

If the process stops before completion is recorded, the same event can be processed again. Faults and recovery can also cause duplicate records and change the order within a key.

Headers set on an `Event` reach the consumer unchanged, including through replication and repair. Names starting with `kaa.` are reserved. Headers are not part of the event's identity: two events with the same key and payload count as the same content.

To collect publish, replication, repair, and commit metrics, implement [SdkMetricsListener](src/main/java/io/github/keemgdeok/kafkaactiveactive/metrics/SdkMetricsListener.java).

## Recovery and consumer switching

[`RepairService.runOnce()`](src/main/java/io/github/keemgdeok/kafkaactiveactive/repair/RepairService.java) compares both logs and copies events missing from either side. Events that arrive after it starts are left for the next run.

To switch a consumer group to the other Kafka:

1. Stop all of its consumers and keep them stopped until the switch is done.
2. Make sure both Kafkas are reachable, then call `GroupTransition.prepare()`. It fills in missing events and completion history.
3. Call `startTarget()` to start consuming from the new Kafka. Completed events are skipped.

If a broker loses the end of its log, for example in a power failure, new events reuse the lost offsets. A consumer whose stored offset was in the lost part throws `LogTruncationException` from `poll()` instead of skipping those events. To recover, switch the group with the steps above. The same Kafka can be the target if the other one is passed as the source. Offsets committed by `0.5.1` or earlier are not checked until the next commit on that partition.

Each Kafka keeps its own offsets, so they are not carried over. [Transition example](demo/src/main/java/io/github/keemgdeok/kafkaactiveactive/demo/DemoMain.java)

In the default mode, `prepare()` reads both logs from the beginning and sets the new Kafka's offsets to 0, so switching takes longer as events accumulate. In finite-retention mode it reads from the last verified position and starts consuming from the events that are still retained. See [ADR-0001](adr/0001-finite-retention-and-completion-lifecycle.md) for details.

A repair must finish within 5 minutes and can index up to 1,000,000 event IDs or about 256 MiB. `prepare()` raises these index limits to `maxCompletedEntries` and `maxCompletedBytes` when those are higher. If it exceeds a limit, or finds that unverified events were already deleted, `prepare()` throws and the new consumer does not start. [Repair defaults](src/main/java/io/github/keemgdeok/kafkaactiveactive/repair/RepairConfig.java)

### Finite-retention limitations

Finite-retention mode is experimental. If any of these limits is a problem, use the default mode.

- **Completed events can be delivered again after a switch.** Kafka deletes whole log segments, so an expired event stays as long as newer events share its segment. By default a segment can cover up to 7 days (`segment.ms`). If the completion history passes `dedupWindow` and is removed first, the event is processed again. The SDK does not check `segment.ms`.
- **Recovery can be blocked once events start to expire.** If no repair finished before the first expiry, or a broker or topic was replaced, repair and switching stop with an error. Replication to the replacement also fails. Running `RepairService` well within `retention.ms` prevents the first case but not the second.
- **A running consumer keeps expired completion history in memory.** At `maxCompletedEntries` (1,000,000 by default), `commit()` throws. To remove expired entries, stop the group and run `CompletionReplicator`.

[Publisher settings](src/main/java/io/github/keemgdeok/kafkaactiveactive/publish/PublishConfig.java) · [Consumer settings](src/main/java/io/github/keemgdeok/kafkaactiveactive/consume/ConsumerSettings.java) · [Design decisions](adr) · [Dual-Host Runbook](infra/dual-host/README.md) · [CI](.github/workflows/ci.yml) · [Build tasks](build.gradle.kts)

[Issues](https://github.com/keemgdeok/kafka-active-active/issues) · [Contributing](CONTRIBUTING.md) · [Apache-2.0](LICENSE)
