# kafka-active-active

[![CI](https://github.com/keemgdeok/kafka-active-active/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/keemgdeok/kafka-active-active/actions/workflows/ci.yml) [![Java 21](https://img.shields.io/badge/Java-21-007396?logo=openjdk&logoColor=white)](https://adoptium.net/temurin/releases/?version=21)

[English](README.md) | [한국어](README.ko.md)

독립된 단일 노드 Kafka 두 대(각 `RF=1`)를 연결하는 Java 21 SDK. key에 따라 발행을 나누고 상대편의 같은 파티션에 복제한다. 완료 이력으로 재전달을 차단한다.

[빠른 실행](#빠른-실행) · [동작 구조](#동작-구조) · [Java 사용법](#java-사용법) · [전달 보장](#전달-보장)

## 빠른 실행

JDK 21, Docker Compose v2, Bash, Python 3 필요. 로컬 포트는 `19092`, `29092`를 사용한다.

```bash
git clone https://github.com/keemgdeok/kafka-active-active.git
cd kafka-active-active
scripts/demo.sh 12 0
```

A가 멈춘 동안 B에서 발행과 소비를 이어간다. A가 돌아오면 데이터와 완료 이력을 복구하고 소비 그룹을 A로 옮긴다. 종료 시 데모 컨테이너와 볼륨을 삭제한다.

`build/reports/demo/events.jsonl`에서 양쪽 `audit` 항목은 `unique_events=12`, `missing=0`이어야 한다. `success` 항목은 `completed_redeliveries=0`이어야 한다.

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

이 SDK는 제3의 장애 영역(quorum voter)을 둘 수 없어 **독립 Kafka 노드 딱 두 대**만 운영하는 환경을 대상으로 한다.

| 구성 | 권장 방식 |
|---|---|
| 1노드 | 단일 Kafka 사용 (Active-Active SDK 불필요) |
| 3노드 이상 (또는 브로커 2대 + 제3 영역 controller witness) | 네이티브 KRaft 클러스터로 쿼럼 장애 조치 |
| 2노드 / 2개 거점 한정 (제3 voter 불가) | 독립 단일 노드 Kafka 두 대(각 `RF=1`)를 이 SDK로 연결 |

2노드 단일 KRaft 클러스터는 쿼럼이 2/2이므로 한 대만 중단돼도 전체가 멈춘다. 이 SDK는 쿼럼 합의를 포기하는 대신 생존 노드 한 대에서 입력과 소비를 이어가며, 각 배포가 단일 브로커이므로 토픽의 `RF=1` 조건은 구조적 전제다.

![A.P0과 B.P1로 RAW 발행, Kafka A와 B 사이 복제, A에서 소비, 수동 전환 후 B에서 소비하는 점선 경로](assets/kafka-routing-consumer-switch.svg)

담당 Kafka에 쓰지 못하거나 ACK 기한이 지나면 상대 Kafka의 같은 파티션에 한 번 쓰기를 시도한다. 한쪽이 응답하지 않는 동안 새 이벤트는 곧바로 상대 Kafka로 보내고, 발행 제한 시간(기본 5초)마다 한 건으로 복귀 여부를 확인한다. 짝수 파티션은 A, 홀수 파티션은 B를 우선 대상으로 사용한다. 각 소비 그룹은 한 번에 Kafka 한 곳에서 모든 파티션을 읽는다. 자동 소비 승격, 클러스터 간 분산 트랜잭션, 장애 중 엄격한 key 순서, 유일하게 남은 사본의 저장소 손실 방어, 외부 시스템 쓰기의 exactly-once는 범위 밖이다.

## Java 사용법

Gradle 저장소에 `mavenCentral()`을 사용하고 SDK 의존성을 추가한다.

```kotlin
implementation("io.github.keemgdeok:kafka-active-active:0.5.0")
```

`a`, `b`는 Kafka별 접속 설정이고 `topic`은 양쪽에서 사용하는 토픽 이름이다.

```java
var publisher = RoutedKafkaPublisher.open(PublishConfig.defaults(topic), a, b);

var resultStage = publisher.send(new Event(eventId, key, payloadBytes));
```

직렬화한 payload를 `byte[]`로 전달한다. 비동기 [발행 결과](#전달-보장)를 처리하고 앱 종료 시 Publisher를 닫는다. 토픽과 Kafka 쌍마다 `ReplicationService` 하나를 실행한다.

| 입력 | 조건 |
|---|---|
| 접속 설정 | A/B별 `bootstrap.servers` 맵과 인증 설정 |
| 이벤트 토픽 | 양쪽에 같은 이름과 동일한 짝수 파티션 수(`2..256`, 예: 2 또는 4)로 만든 새 SDK 전용 토픽, 복제 계수 1, offset 0부터 이력 보존 |
| 보존 설정 | 기본(`RetentionMode.INFINITE`): `cleanup.policy=delete`, `retention.ms=-1`, `retention.bytes=-1`. 실험적 유한 보존(`RetentionMode.FINITE_WINDOW` + `ConsumerSettings.withDedupWindow(Duration)`): `cleanup.policy=delete`, `retention.ms > 0`, `retention.bytes=-1` 및 `dedupWindow >= retention.ms + clockSkewBuffer`. [알려진 한계](#유한-보존-모드의-한계) 참고 |
| 이벤트 크기 | `maxEventBytes` 기본값은 UTF-8 이벤트 ID, UTF-8 key, payload를 합해 900,000바이트다. 발행·복제·소비·복구에 같은 값을 사용한다. |

SDK 헤더가 없거나 복제 크기 한도를 초과한 레코드가 있으면 그 레코드를 읽는 쪽의 복제가 멈출 수 있다. 이벤트·내부 토픽, 소비 그룹 offset, transactional ID에 접근할 권한이 필요하다. [Compose 설정](infra/compose.yaml)

### 발행 예제

Kafka 두 대를 시작하고 양쪽에 `events`를 만든다.

```bash
docker compose -f infra/compose.yaml up -d --wait kafka-a kafka-b
docker compose -f infra/compose.yaml run --rm init-topics
```

두 명령을 각각 다른 터미널에서 실행한다. 첫 번째 프로세스가 복제를 담당한다.

```bash
KAA_REPLICATION_ENABLED=true ./gradlew --no-daemon runProducerExample

KAA_REPLICATION_ENABLED=false ./gradlew --no-daemon runProducerExample
```

한 터미널에 탭으로 구분된 이벤트를 입력한다. 새 이벤트마다 고유 ID를 쓴다.

```text
order-002	customer-42	hello
```

`replication=true`는 설정된 역할이다. 양방향 상태는 `ReplicationService.status()`로 확인한다. Ctrl+D로 입력을 끝내고 기존 담당 프로세스가 종료된 뒤 교체한다. [발행 예제](demo/src/main/java/io/github/keemgdeok/kafkaactiveactive/demo/ProducerExample.java)

<details>
<summary>발행·복제·소비 Java 예제</summary>

저장소와 나란히 `sdk-example`을 만들고 `sdk-example/settings.gradle.kts`를 작성한다.

```kotlin
rootProject.name = "sdk-example"
```

`sdk-example/build.gradle.kts`를 작성한다.

```kotlin
plugins { application }
repositories { mavenCentral() }
java { toolchain.languageVersion.set(JavaLanguageVersion.of(21)) }
dependencies { implementation("io.github.keemgdeok:kafka-active-active:0.5.0") }
application { mainClass.set("Example") }
```

발행 예제 두 개를 종료한 뒤 실행한다. 코드는 `sdk-example/src/main/java/Example.java`에 저장한다.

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

저장소 루트에서 실행한다.

```bash
./gradlew --no-daemon -p ../sdk-example run
```

새 토픽의 첫 실행에서 `order-001`이 출력된다. 다시 실행하면 완료된 ID가 걸러진다. Consumer의 생성·poll·commit·close는 같은 스레드에서 수행한다. `commit()`은 이 스레드에서 Kafka I/O를 마친 뒤 `CommitResult`를 직접 반환한다.

</details>

예제가 종료되면 Kafka를 내린다. 볼륨은 유지한다.

```bash
docker compose -f infra/compose.yaml down
```

## 전달 보장

| 발행 결과 | 반환 시점의 근거 |
|---|---|
| `CONFIRMED` | 양쪽 Kafka의 저장 ACK |
| `ACCEPTED_DEGRADED` | 한쪽 저장 ACK. 복제 전에 유일한 사본을 잃으면 이벤트가 유실될 수 있음 |
| `UNKNOWN` | 저장 미확정. 이벤트가 이미 기록됐을 수 있음 |
| `REJECTED` | 기록 시도 전 거절 |

`UNKNOWN`은 같은 ID·key·payload로 재시도한다. `REJECTED`는 원인을 해결한 뒤 재시도한다.

커밋은 파티션별로 동기 수행한다(`ActiveKafkaConsumer.commit(ProcessedBatch)`가 `CommitResult`를 직접 반환). `CONFIRMED`는 새로 완료한 ID를 양쪽에서, `LOCAL_ONLY`는 활성 Kafka에서 확인한다. `UNKNOWN`이면 같은 Kafka에서 같은 그룹을 다시 연다. 완료 기록 전에 중단되면 처리가 반복될 수 있다. 장애·복구 중에는 중복 레코드와 동일 key의 순서 변경이 발생할 수 있다. [CommitResult](src/main/java/io/github/keemgdeok/kafkaactiveactive/consume/CommitResult.java)

선택적 커스텀 `Event` 헤더(예약 접두사 `kaa.` 제외)는 SHA-256 `(key, payload)` 식별 해시를 변경하지 않고 발행·스트리밍 복제·복구·소비 전 구간에 전달된다. 추가 런타임 의존성 없이 [SdkMetricsListener](src/main/java/io/github/keemgdeok/kafkaactiveactive/metrics/SdkMetricsListener.java)를 전달해 발행 결과·지연, 복제 배치·실패, 복구 결과, 완료 이력 리플레이 시간, 컨슈머 커밋 지표를 수집할 수 있다.

## 복구와 소비 전환

`RepairService.runOnce()`는 캡처한 로그 범위의 누락 사본을 보충한다. [RepairService](src/main/java/io/github/keemgdeok/kafkaactiveactive/repair/RepairService.java)

수동 전환 시 기존 Consumer를 모두 종료하고 중지 상태를 유지한다. 양쪽 Kafka에 접근할 수 있을 때 `GroupTransition.prepare()`로 데이터와 완료 이력을 복구한 뒤 `startTarget()`을 호출한다. Offset은 각 Kafka에서 따로 관리한다. 전환 대상은 복구한 완료 이력으로 이미 처리한 이벤트를 건너뛴다. [전환 예제](demo/src/main/java/io/github/keemgdeok/kafkaactiveactive/demo/DemoMain.java)

기본 무한 보존 모드에서는 전환 준비 중 데이터 복구가 양쪽 이벤트 로그를 offset 0부터 캡처한 경계까지 스캔하고 대상 오프셋을 0으로 재설정한다. 실험적 유한 보존 모드(`RetentionMode.FINITE_WINDOW` / `ConsumerSettings.withDedupWindow(Duration)`)에서는 `RepairService`가 세대별 수렴 워터마크(`__kaa_repair_watermark_<hash>`)로 증분 스캔하고, `CompletionReplicator`가 `dedupWindow`가 지난 `v2` 마커를 tombstone으로 만료시키며, `GroupTransition`은 offset 0 대신 파티션별 유한 재개 오프셋(`>= targetBeginningOffset`)에서 대상 Consumer를 시작한다. 복구 제한 시간은 5분이며 스캔 윈도우당 인덱스 한도는 고유 이벤트 ID 100만 개와 추정 크기 256 MiB 중 먼저 도달하는 값이다. 한도를 넘거나 미검증 보존 삭제가 감지되면 준비가 fail-closed로 실패하고 대상 Consumer는 시작되지 않는다. [복구 기본값](src/main/java/io/github/keemgdeok/kafkaactiveactive/repair/RepairConfig.java)

### 유한 보존 모드의 한계

유한 보존 모드는 실험 기능이다. 아래 한계를 받아들일 수 없다면 기본 무한 보존 모드를 사용한다.

- **전환 후 완료된 이벤트가 다시 전달될 수 있다.** Kafka는 로그를 세그먼트 단위로 삭제하므로 이벤트가 `retention.ms`보다 `segment.ms`(기본 7일)만큼, 또는 그 이상 오래 남을 수 있다. 반면 완료 마커는 `dedupWindow`가 지나면 만료된다. SDK는 `segment.ms`를 검사하지 않는다.
- **이벤트가 만료된 뒤에는 복구가 막힐 수 있다.** 브로커나 토픽을 교체했거나 첫 만료 전에 성공한 복구가 없으면 복구와 `GroupTransition`이 fail-closed로 실패한다. 남은 Kafka에서 교체된 Kafka로 가는 복제도 실패한다. `RepairService`를 `retention.ms`보다 충분히 짧은 주기로 실행해야 하며, 이것으로도 교체 상황은 해결되지 않는다.
- **실행 중인 Consumer는 만료된 완료 ID를 메모리에서 지우지 않는다.** `maxCompletedEntries`(기본 100만 개)에 도달하면 `commit()`이 예외를 던진다. 만료된 마커는 그룹을 중지한 상태에서 `CompletionReplicator`를 실행해야만 제거된다.

[발행 설정](src/main/java/io/github/keemgdeok/kafkaactiveactive/publish/PublishConfig.java) · [소비 설정](src/main/java/io/github/keemgdeok/kafkaactiveactive/consume/ConsumerSettings.java) · [ADR-0001 (유한 보존 설계)](adr/0001-finite-retention-and-completion-lifecycle.md) · [Dual-Host 검증 런북](infra/dual-host/README.md) · [CI](.github/workflows/ci.yml) · [빌드 작업](build.gradle.kts)

[이슈](https://github.com/keemgdeok/kafka-active-active/issues) · [기여 가이드](CONTRIBUTING.md) · [Apache-2.0](LICENSE)
