# kafka-active-active

[![CI](https://github.com/keemgdeok/kafka-active-active/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/keemgdeok/kafka-active-active/actions/workflows/ci.yml) [![Java 21](https://img.shields.io/badge/Java-21-007396?logo=openjdk&logoColor=white)](https://adoptium.net/temurin/releases/?version=21)

[English](README.md) | [한국어](README.ko.md)

Java 21 SDK for two independent single-node Kafka deployments (`RF=1` each). Routes writes by key, replicates records to the same partition on the peer, and filters completed events.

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

This SDK targets environments limited to **exactly two independent Kafka nodes** (for example, two hosts or two sites with no third failure domain for a quorum voter).

| Topology | Recommended approach |
|---|---|
| 1 node | Single Kafka broker; no active-active SDK needed |
| 3+ nodes (or 2 brokers + 3rd-site controller witness) | Native KRaft cluster with quorum failover |
| Exactly 2 nodes / 2 sites (no 3rd voter) | Two independent single-node Kafkas (`RF=1` each) connected with this SDK |

A single 2-node KRaft cluster requires a 2/2 quorum, so losing either node stops the cluster. Running two independent single-node deployments trades quorum consensus for availability on the surviving node; `RF=1` per topic is a direct consequence of each deployment having one broker.

![RAW routing to A.P0 and B.P1, replication between Kafka A and B, active consumption from A, and a dashed consumer path from B after a manual switch](assets/kafka-routing-consumer-switch.svg)

If the preferred write fails or its ACK deadline expires, the SDK attempts one write to the same partition on the other Kafka. While a Kafka is unresponsive, new events go straight to the other one, with one probe per publish timeout (5 seconds by default). Even partitions prefer Cluster A and odd partitions prefer Cluster B. Each consumer group reads all partitions on one Kafka at a time. Automatic consumer promotion, cross-cluster distributed transactions, strict per-key ordering during faults, protection against losing the sole surviving copy, and external-sink exactly-once delivery are out of scope.

## Java usage

With `mavenCentral()` in your Gradle repositories, add the SDK dependency.

```kotlin
implementation("io.github.keemgdeok:kafka-active-active:0.5.1")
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

A record without SDK headers or larger than the replication size limit can stop replication from its source broker. The SDK requires access to event and internal topics, group offsets, and transactional IDs. [Compose configuration](infra/compose.yaml)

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
dependencies { implementation("io.github.keemgdeok:kafka-active-active:0.5.1") }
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

| Publish result | Evidence at response time |
|---|---|
| `CONFIRMED` | Storage ACKs from both Kafka deployments |
| `ACCEPTED_DEGRADED` | One storage ACK. Losing the only copy before replication can lose the event |
| `UNKNOWN` | Storage unconfirmed. The event may already exist |
| `REJECTED` | Rejected before a write attempt |

Retry `UNKNOWN` with the same ID, key, and payload. Resolve the cause of `REJECTED` before retrying.

Consumer commits are synchronous and per partition (`ActiveKafkaConsumer.commit(ProcessedBatch)` returns `CommitResult` directly). `CONFIRMED` verifies newly completed IDs on both sides. `LOCAL_ONLY` verifies them on the active Kafka. On `UNKNOWN`, reopen the same group on the same Kafka. Processing can repeat before completion is recorded. Faults and recovery can cause duplicates and change order within a key. [CommitResult](src/main/java/io/github/keemgdeok/kafkaactiveactive/consume/CommitResult.java)

Optional custom `Event` headers (excluding the reserved `kaa.` prefix) propagate across publish, streaming replication, repair, and consumption without changing the SHA-256 `(key, payload)` identity hash. Pass an [SdkMetricsListener](src/main/java/io/github/keemgdeok/kafkaactiveactive/metrics/SdkMetricsListener.java) to observe publish outcomes/latency, replication batches/failures, repair runs, completion replay duration, and consumer commits with zero extra runtime dependencies.

## Recovery and consumer switching

`RepairService.runOnce()` fills missing copies within a captured log boundary. [RepairService](src/main/java/io/github/keemgdeok/kafkaactiveactive/repair/RepairService.java)

For a manual switch, stop all source consumers and keep them stopped. With both Kafka deployments reachable, use `GroupTransition.prepare()` to recover data and completion history, then call `startTarget()`. Each Kafka keeps its own offsets. The target uses the recovered completion history to skip completed events. [Transition example](demo/src/main/java/io/github/keemgdeok/kafkaactiveactive/demo/DemoMain.java)

During preparation in default infinite-history mode, data repair scans both event logs from offset 0 up to the captured boundaries and resets target offsets to 0. In experimental finite-retention mode (`RetentionMode.FINITE_WINDOW` / `ConsumerSettings.withDedupWindow(Duration)`), `RepairService` tracks generation-scoped convergence watermarks (`__kaa_repair_watermark_<hash>`), `CompletionReplicator` expires `v2` markers older than `dedupWindow` via tombstones, and `GroupTransition` resumes the target consumer from bounded per-partition offsets (`>= targetBeginningOffset`) instead of offset 0. Repair has a 5-minute deadline and an index limit of 1,000,000 unique event IDs or an estimated 256 MiB per scan window; if a limit is exceeded or unverified retention deletion is detected, preparation fails closed before the target consumer starts. [Repair defaults](src/main/java/io/github/keemgdeok/kafkaactiveactive/repair/RepairConfig.java)

### Finite-retention limitations

Finite-retention mode is experimental. Use the default infinite mode where these limits are not acceptable.

- **Completed events can be delivered again after a switch.** Kafka deletes whole log segments, so an event can outlive `retention.ms` by up to `segment.ms` (7 days by default) or longer, while its completion marker expires after `dedupWindow`. The SDK does not check `segment.ms`.
- **Recovery can be blocked once events expire.** If a broker or topic is replaced, or no repair succeeded before the first expiry, repair and `GroupTransition` fail closed. Replication from the surviving Kafka to a replacement also fails. Run `RepairService` periodically, well within `retention.ms`; this does not cover replacement.
- **A running consumer does not evict expired completion IDs.** At `maxCompletedEntries` (1,000,000 by default), `commit()` throws. Expired markers are removed only by `CompletionReplicator` while the group is stopped.

[Publisher settings](src/main/java/io/github/keemgdeok/kafkaactiveactive/publish/PublishConfig.java) · [Consumer settings](src/main/java/io/github/keemgdeok/kafkaactiveactive/consume/ConsumerSettings.java) · [ADR-0001 (Finite Retention)](adr/0001-finite-retention-and-completion-lifecycle.md) · [Dual-Host Runbook](infra/dual-host/README.md) · [CI](.github/workflows/ci.yml) · [Build tasks](build.gradle.kts)

[Issues](https://github.com/keemgdeok/kafka-active-active/issues) · [Contributing](CONTRIBUTING.md) · [Apache-2.0](LICENSE)
