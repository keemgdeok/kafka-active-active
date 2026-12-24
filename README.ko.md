# kafka-active-active

[![CI](https://github.com/keemgdeok/kafka-active-active/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/keemgdeok/kafka-active-active/actions/workflows/ci.yml) [![Java 21](https://img.shields.io/badge/Java-21-007396?logo=openjdk&logoColor=white)](https://adoptium.net/temurin/releases/?version=21)

[English](README.md) | [한국어](README.ko.md)

Kafka를 두 대까지만 둘 수 있는 환경을 위한 Java 21 SDK다. 두 대를 하나의 KRaft 클러스터로 묶으면 한 대만 멈춰도 과반수를 채우지 못해 전체가 멈춘다. 그래서 각각을 독립된 단일 노드 Kafka(`RF=1`)로 운영하고, 둘 사이의 복제와 장애 시 우회를 SDK가 맡는다.

이벤트는 key에 따라 A와 B에 나눠 발행하고, 반대쪽의 같은 파티션에 복제한다. 한쪽이 멈추면 남은 쪽에 발행한다. 읽는 Kafka를 바꿀 때는 완료 이력을 보고 이미 처리한 이벤트를 건너뛴다.

[빠른 실행](#빠른-실행) · [동작 구조](#동작-구조) · [Java 사용법](#java-사용법) · [전달 보장](#전달-보장)

## 빠른 실행

JDK 21, Docker Compose v2, Bash, Python 3가 필요하다. 로컬 포트 `19092`와 `29092`를 사용한다.

```bash
git clone https://github.com/keemgdeok/kafka-active-active.git
cd kafka-active-active
scripts/demo.sh 12 0
```

데모는 A를 멈추고 B에서 발행과 소비를 이어간다. A를 다시 켜면 빠진 데이터와 완료 이력을 채우고 소비 그룹을 A로 옮긴다. 데모가 끝나면 컨테이너와 볼륨은 삭제된다.

결과는 `build/reports/demo/events.jsonl`에 남는다. A와 B의 `audit` 항목이 모두 `unique_events=12`, `missing=0`이고 `success` 항목이 `completed_redeliveries=0`이면 정상이다.

![scripts/demo.sh 12 0 실행 터미널 데모: 정상 라우팅, Kafka A 장애 우회, 복구·전환, 무유실 감사](assets/demo-terminal.svg)

<details>
<summary>실제 실행 로그 발췌 (<code>events.jsonl</code>, v0.5.0)</summary>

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

## 동작 구조

브로커를 세 대 이상 두거나 제3의 장소에 controller를 하나 더 둘 수 있다면 이 SDK보다 KRaft 클러스터가 낫다.

| 환경 | 권장 구성 |
|---|---|
| 1대 | 단일 Kafka. 이 SDK는 필요 없음 |
| 3대 이상, 또는 브로커 2대와 제3의 장소에 둔 controller | KRaft 클러스터 |
| 2대뿐이고 제3의 장소가 없음 | 독립된 단일 노드 Kafka 두 대를 이 SDK로 연결 |

Kafka마다 브로커가 한 대이므로 토픽의 복제 계수는 항상 1이다. 한 대가 멈춰도 발행과 소비를 계속할 수 있지만, 복제되기 전에 디스크를 잃으면 그 이벤트는 복구할 수 없다.

![A.P0과 B.P1로 RAW 발행, Kafka A와 B 사이 복제, A에서 소비, 수동 전환 후 B에서 소비하는 점선 경로](assets/kafka-routing-consumer-switch.svg)

짝수 파티션은 A에, 홀수 파티션은 B에 먼저 쓴다. 쓰기에 실패하거나 제때 ACK가 오지 않으면 반대쪽 Kafka의 같은 파티션에 한 번 더 쓴다. 한쪽이 계속 응답하지 않으면 새 이벤트는 처음부터 반대쪽으로 보낸다. 이때도 발행 제한 시간(기본 5초)마다 한 건은 원래 Kafka로 보내 복구됐는지 확인한다.

소비 그룹은 한 번에 한쪽 Kafka에서만 모든 파티션을 읽는다.

다음은 지원하지 않는다.

- Consumer 자동 전환
- 두 Kafka에 걸친 트랜잭션
- 장애 중 key별 순서 보장
- 하나 남은 사본까지 잃었을 때의 복구
- 외부 시스템에 대한 exactly-once 쓰기

## Java 사용법

Gradle 저장소에 `mavenCentral()`을 넣고 의존성을 추가한다.

```kotlin
implementation("io.github.keemgdeok:kafka-active-active:0.5.2")
```

`a`와 `b`에는 각 Kafka의 접속 설정을, `topic`에는 양쪽에서 함께 쓰는 토픽 이름을 넣는다.

```java
var publisher = RoutedKafkaPublisher.open(PublishConfig.defaults(topic), a, b);

var resultStage = publisher.send(new Event(eventId, key, payloadBytes));
```

payload는 직렬화해서 `byte[]`로 넘긴다. `send()`는 비동기이므로 [발행 결과](#전달-보장)를 확인하고, 앱을 종료할 때 Publisher를 닫는다. `ReplicationService`는 토픽과 Kafka 쌍마다 하나만 실행한다.

| 항목 | 조건 |
|---|---|
| 접속 설정 | A와 B 각각의 `bootstrap.servers`와 인증 설정 |
| 이벤트 토픽 | 이 SDK만 쓰는 새 토픽. 양쪽의 이름과 파티션 수가 같아야 한다. 파티션 수는 2~256 사이의 짝수, 복제 계수는 1이며 offset 0부터 기록이 남아 있어야 한다. |
| 보존 설정 | 기본(`RetentionMode.INFINITE`): `cleanup.policy=delete`, `retention.ms=-1`, `retention.bytes=-1`<br>유한 보존, 실험 기능(`RetentionMode.FINITE_WINDOW`와 `ConsumerSettings.withDedupWindow(Duration)`): `cleanup.policy=delete`, `retention.ms > 0`, `retention.bytes=-1`, `dedupWindow >= retention.ms + clockSkewBuffer`. [알려진 한계](#유한-보존-모드의-한계)를 먼저 확인한다. |
| 이벤트 크기 | 이벤트 ID와 key(UTF-8), payload를 합쳐 기본 900,000바이트까지(`maxEventBytes`). 발행, 복제, 소비, 복구에 같은 값을 쓴다. |

토픽에 SDK 헤더가 없거나 크기 한도를 넘는 레코드가 있으면 그 Kafka에서 나가는 복제가 멈출 수 있다. 접속 계정에는 이벤트 토픽과 내부 토픽, 소비 그룹 offset, transactional ID에 대한 권한이 필요하다. [Compose 설정](infra/compose.yaml)

### 발행 예제

Kafka 두 대를 띄우고 양쪽에 `events` 토픽을 만든다.

```bash
docker compose -f infra/compose.yaml up -d --wait kafka-a kafka-b
docker compose -f infra/compose.yaml run --rm init-topics
```

아래 명령을 터미널 두 개에서 하나씩 실행한다. 복제는 첫 번째 프로세스가 맡는다.

```bash
KAA_REPLICATION_ENABLED=true ./gradlew --no-daemon runProducerExample

KAA_REPLICATION_ENABLED=false ./gradlew --no-daemon runProducerExample
```

둘 중 한 터미널에 이벤트를 탭으로 구분해 입력한다. ID는 이벤트마다 다르게 쓴다.

```text
order-002	customer-42	hello
```

출력에 나오는 `replication=true`는 설정값일 뿐이다. 실제 복제 상태는 `ReplicationService.status()`에서 방향별로 확인한다. 복제를 맡은 프로세스를 바꾸려면 Ctrl+D로 입력을 끝내고, 완전히 종료된 뒤 새 프로세스를 띄운다. [발행 예제](demo/src/main/java/io/github/keemgdeok/kafkaactiveactive/demo/ProducerExample.java)

<details>
<summary>발행·복제·소비 Java 예제</summary>

이 저장소 옆에 `sdk-example` 폴더를 만들고 `sdk-example/settings.gradle.kts`를 작성한다.

```kotlin
rootProject.name = "sdk-example"
```

`sdk-example/build.gradle.kts`를 작성한다.

```kotlin
plugins { application }
repositories { mavenCentral() }
java { toolchain.languageVersion.set(JavaLanguageVersion.of(21)) }
dependencies { implementation("io.github.keemgdeok:kafka-active-active:0.5.2") }
application { mainClass.set("Example") }
```

앞의 발행 예제를 모두 종료하고, 아래 코드를 `sdk-example/src/main/java/Example.java`에 저장한다.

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

이 저장소의 루트에서 실행한다.

```bash
./gradlew --no-daemon -p ../sdk-example run
```

새 토픽에서 처음 실행하면 `order-001`이 출력된다. 다시 실행하면 이미 완료한 이벤트라 출력되지 않는다. Consumer는 생성부터 poll, commit, close까지 한 스레드에서 다뤄야 한다. `commit()`은 Kafka 기록이 끝날 때까지 기다렸다가 `CommitResult`를 반환한다.

</details>

예제를 다 돌렸으면 Kafka를 내린다. 볼륨은 남는다.

```bash
docker compose -f infra/compose.yaml down
```

## 전달 보장

| 발행 결과 | 의미 |
|---|---|
| `CONFIRMED` | 양쪽 Kafka에 저장된 것을 확인함 |
| `ACCEPTED_DEGRADED` | 한쪽 저장만 확인됨. 복제 전에 그 사본을 잃으면 이벤트도 사라짐 |
| `UNKNOWN` | 저장 여부를 확인하지 못함. 이미 저장됐을 수도 있음 |
| `REJECTED` | 쓰기 전에 거절됨 |

`UNKNOWN`이면 같은 ID, key, payload로 다시 보낸다. `REJECTED`는 원인을 해결하고 다시 보낸다.

이미 쓴 이벤트 ID를 다른 내용에 다시 쓰면 안 된다. Publisher는 이를 검사하지 않으므로 두 이벤트 모두 `CONFIRMED`를 받을 수 있다. 그 뒤 소비, 복구, 전환은 두 번째 이벤트에서 멈추고 더 진행하지 못한다. 예외 메시지에 이벤트 ID, 파티션, offset이 나온다. SDK에는 이런 레코드를 건너뛰거나 지우는 기능이 없어서 새 토픽으로 옮겨야 한다.

소비 결과는 `commit()`이 반환하는 [CommitResult](src/main/java/io/github/keemgdeok/kafkaactiveactive/consume/CommitResult.java)로 확인한다. `CONFIRMED`는 완료 이력이 양쪽에 저장된 것을 확인했다는 뜻이고, `LOCAL_ONLY`는 지금 읽는 Kafka에서만 확인했다는 뜻이다. `UNKNOWN`이면 Consumer를 닫고 같은 Kafka에서 같은 그룹으로 다시 연다.

Consumer는 기본 모드에서도 완료 이력 전체를 메모리에 둔다. `maxCompletedEntries`(기본 100만 개)나 `maxCompletedBytes`에 이르면 `commit()`이 예외를 던진다. 토픽이 한도에 이르기 전에 두 값과 힙 크기를 늘려야 한다.

완료 이력을 저장하기 전에 프로세스가 멈추면 같은 이벤트를 다시 처리할 수 있다. 장애나 복구 중에는 레코드가 중복되거나 같은 key의 순서가 바뀔 수도 있다.

`Event`에 넣은 헤더는 복제와 복구를 거쳐 Consumer까지 그대로 전달된다. `kaa.`로 시작하는 이름은 SDK가 쓰므로 사용할 수 없다. 헤더가 달라도 key와 payload가 같으면 같은 내용으로 본다.

발행, 복제, 복구, 커밋 지표가 필요하면 [SdkMetricsListener](src/main/java/io/github/keemgdeok/kafkaactiveactive/metrics/SdkMetricsListener.java)를 구현해 넘긴다.

## 복구와 소비 전환

[`RepairService.runOnce()`](src/main/java/io/github/keemgdeok/kafkaactiveactive/repair/RepairService.java)는 양쪽 로그를 비교해 한쪽에 빠진 이벤트를 채운다. 실행을 시작한 뒤에 들어온 이벤트는 다음 실행에서 처리한다.

읽는 Kafka는 다음 순서로 직접 바꾼다.

1. 기존 Consumer를 모두 종료하고, 전환이 끝날 때까지 다시 켜지 않는다.
2. 양쪽 Kafka에 모두 접속되는지 확인하고 `GroupTransition.prepare()`를 호출한다. 빠진 이벤트와 완료 이력이 채워진다.
3. `startTarget()`으로 새 Kafka에서 소비를 시작한다. 이미 완료한 이벤트는 건너뛴다.

정전 등으로 브로커가 로그 끝부분을 잃으면 새 이벤트가 잃어버린 offset을 다시 쓴다. 저장해 둔 offset이 그 구간에 있던 Consumer는 새 이벤트를 건너뛰지 않고 `poll()`에서 `LogTruncationException`을 던진다. 이때는 위 순서로 그룹을 전환해 복구한다. 반대쪽 Kafka를 source로 넘기면 같은 Kafka로도 전환할 수 있다. `0.5.1` 이하에서 커밋한 offset은 그 파티션에서 다음 커밋이 있을 때까지 검사하지 못한다.

offset은 Kafka마다 따로 관리하므로 옮겨지지 않는다. [전환 예제](demo/src/main/java/io/github/keemgdeok/kafkaactiveactive/demo/DemoMain.java)

기본 모드에서는 `prepare()`가 양쪽 로그를 처음부터 읽고, 새 Kafka의 offset을 0으로 맞춘다. 이벤트가 쌓일수록 전환이 오래 걸린다. 유한 보존 모드에서는 지난번에 확인한 위치부터 읽고, 아직 남아 있는 이벤트부터 소비한다. 자세한 동작은 [ADR-0001](adr/0001-finite-retention-and-completion-lifecycle.md)에 있다.

복구는 5분 안에 끝나야 하며, 한 번에 이벤트 ID 100만 개 또는 메모리 약 256 MiB까지 다룬다. `maxCompletedEntries`와 `maxCompletedBytes`가 이보다 크면 `prepare()`는 그 값을 한도로 쓴다. 한도를 넘거나 확인하지 않은 이벤트가 이미 삭제됐다면 `prepare()`가 예외를 던지고 새 Consumer는 시작되지 않는다. [복구 기본값](src/main/java/io/github/keemgdeok/kafkaactiveactive/repair/RepairConfig.java)

### 유한 보존 모드의 한계

유한 보존 모드는 아직 실험 기능이다. 아래 한계가 문제가 된다면 기본 모드를 사용한다.

- **전환한 뒤 이미 완료한 이벤트가 다시 올 수 있다.** Kafka는 로그를 세그먼트 단위로 지우므로, 같은 세그먼트에 최근 이벤트가 있으면 `retention.ms`가 지난 이벤트도 남는다. 세그먼트 하나에는 기본 설정으로 최대 7일(`segment.ms`)치가 담긴다. 그사이 완료 이력이 `dedupWindow`를 넘겨 먼저 지워지면 그 이벤트를 다시 처리하게 된다. SDK는 `segment.ms`를 검사하지 않는다.
- **이벤트가 만료되기 시작하면 복구하지 못할 수 있다.** 첫 만료 전에 복구를 한 번도 마치지 못했거나 브로커나 토픽을 새것으로 교체했다면, 복구와 전환이 오류를 내고 중단된다. 교체한 Kafka로 가는 복제도 실패한다. `RepairService`를 `retention.ms`보다 충분히 짧은 주기로 실행하면 첫 번째 경우는 막을 수 있지만, 교체한 경우는 해결되지 않는다.
- **Consumer가 실행되는 동안에는 만료된 완료 이력도 메모리에 남는다.** `maxCompletedEntries`(기본 100만 개)에 이르면 `commit()`이 예외를 던진다. 만료된 이력을 지우려면 소비 그룹을 멈추고 `CompletionReplicator`를 실행해야 한다.

[발행 설정](src/main/java/io/github/keemgdeok/kafkaactiveactive/publish/PublishConfig.java) · [소비 설정](src/main/java/io/github/keemgdeok/kafkaactiveactive/consume/ConsumerSettings.java) · [설계 결정(ADR)](adr) · [호스트 두 대에서 검증하기](infra/dual-host/README.md) · [CI](.github/workflows/ci.yml) · [빌드 작업](build.gradle.kts)

[이슈](https://github.com/keemgdeok/kafka-active-active/issues) · [기여 가이드](CONTRIBUTING.md) · [Apache-2.0](LICENSE)
