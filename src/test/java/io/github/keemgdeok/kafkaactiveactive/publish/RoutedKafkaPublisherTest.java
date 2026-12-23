package io.github.keemgdeok.kafkaactiveactive.publish;

import static io.github.keemgdeok.kafkaactiveactive.publish.PublishResult.Status.*;
import static org.junit.jupiter.api.Assertions.*;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import io.github.keemgdeok.kafkaactiveactive.internal.EventCodec;
import io.github.keemgdeok.kafkaactiveactive.replication.LogIdentity;
import io.github.keemgdeok.kafkaactiveactive.replication.ReplicationAck;

class RoutedKafkaPublisherTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Event EVENT = new Event("event-1", "kafka", new byte[] {1, 2, 3});
    private static final LogIdentity A = new LogIdentity("a", "topic-a");
    private static final LogIdentity B = new LogIdentity("b", "topic-b");
    private static final AcknowledgementReader.Generation AB = new AcknowledgementReader.Generation(A, B);
    private static final AcknowledgementReader.Generation BA = new AcknowledgementReader.Generation(B, A);
    private final AtomicLong clock = new AtomicLong();
    private final ControlledProducer a = new ControlledProducer();
    private final ControlledProducer b = new ControlledProducer();
    private final RoutedKafkaPublisher publisher = new RoutedKafkaPublisher(
            new PublishConfig("events", TIMEOUT, 1, 128, Duration.ofMillis(200)), a, b, clock::get);

    RoutedKafkaPublisherTest() { publisher.observe(0, AB); publisher.observe(1, BA); }
    @AfterEach void close() { a.unblock.countDown(); b.unblock.countDown(); publisher.close(); }

    @Test void invalidReaderPropertiesDoNotLeaveNativeProducersRunning() {
        var aProperties = new HashMap<String, Object>();
        aProperties.put("bootstrap.servers", "localhost:19092");
        aProperties.put("unused.custom.property", null);
        var bProperties = Map.<String, Object>of("bootstrap.servers", "localhost:29092");

        var before = nativeProducerThreads();
        assertThrows(NullPointerException.class,
                () -> RoutedKafkaPublisher.open(PublishConfig.defaults("events"), aProperties, bProperties));
        var remaining = nativeProducerThreads();
        remaining.removeAll(before);
        assertTrue(remaining.isEmpty(), () -> "producer threads left after failed open: " + remaining);
    }

    private static Set<Long> nativeProducerThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("kafka-producer-network-thread"))
                .map(Thread::threadId)
                .collect(Collectors.toSet());
    }

    @Test void preferredRawAndReplicaAckConfirmTwoStoresWithoutSecondRaw() throws Exception {
        assertEquals(0, EVENT.partition());
        var response = publisher.send(EVENT).toCompletableFuture();
        var raw = a.next(); a.completeNext();
        clock.set(Duration.ofSeconds(2).toNanos()); publisher.expirePending();
        assertTrue(b.history().isEmpty(), "receipt lag must not trigger RAW fallback");
        assertFalse(response.isDone());
        receipt(0, ack(raw, EVENT, 0, 7));
        var result = response.get(2, TimeUnit.SECONDS);
        assertEquals(CONFIRMED, result.status());
        assertEquals(PublishResult.Evidence.DIRECT_RAW_ACK, result.clusterA().evidence());
        assertEquals(PublishResult.Evidence.REPLICATION_ACK, result.clusterB().evidence());
        assertEquals(7L, result.clusterB().offset()); assertEquals(0, publisher.pendingRequests());
        assertArrayEquals(new byte[]{2}, raw.headers().lastHeader(EventCodec.FORMAT_HEADER).value());
    }
    @Test void partitionOneStartsOnBAndConfirmationCountsAReplica() throws Exception {
        var event = new Event("b-raw", "hello", new byte[]{1}); assertEquals(1, event.partition());
        var response = publisher.send(event).toCompletableFuture(); var raw = b.next(); b.completeNext();
        receipt(1, ack(raw, event, 0, 9));
        assertEquals(CONFIRMED, response.get(2, TimeUnit.SECONDS).status()); assertTrue(a.history().isEmpty());
    }
    @Test void earlyReceiptNeverInventsSourceRawAck() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); var raw = a.next();
        receipt(0, ack(raw, EVENT, 0, 8)); assertFalse(response.isDone());
        a.completeNext(); assertEquals(CONFIRMED, response.get(2, TimeUnit.SECONDS).status());
    }
    @Test void replicaReceiptAndFallbackRawAckStillCannotInventMissingPreferredRawAck() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); var raw = a.next();
        receipt(0, ack(raw, EVENT, 0, 4)); fallback(); b.next(); b.completeNext(); expire();
        var result = response.get(2, TimeUnit.SECONDS);
        assertEquals(ACCEPTED_DEGRADED, result.status());
        assertEquals(PublishResult.Delivery.UNCONFIRMED, result.clusterA().delivery());
        assertEquals(PublishResult.Evidence.DIRECT_RAW_ACK, result.clusterB().evidence());
        a.completeNext(); assertEquals(result, response.join());
    }
    @Test void absentPreferredAckFallsBackOnceWithSameIdentityAndNewAttempt() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); var left = a.next();
        fallback(); var right = b.next(); publisher.expirePending();
        assertArrayEquals(left.key(), right.key()); assertArrayEquals(left.value(), right.value());
        assertArrayEquals(left.headers().lastHeader(EventCodec.EVENT_ID_HEADER).value(),
                right.headers().lastHeader(EventCodec.EVENT_ID_HEADER).value());
        assertFalse(java.util.Arrays.equals(left.headers().lastHeader(EventCodec.ATTEMPT_HEADER).value(),
                right.headers().lastHeader(EventCodec.ATTEMPT_HEADER).value()));
        assertEquals(0, right.partition()); assertEquals(1, b.history().size());
        b.completeNext(); a.completeNext(); assertEquals(CONFIRMED, response.get(2, TimeUnit.SECONDS).status());
    }
    @Test void preferredFailureFallsBackImmediatelyAndOneAckIsDegradedAtDeadline() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); a.next(); a.errorNext(new TimeoutException());
        b.next(); b.completeNext(); expire();
        assertEquals(ACCEPTED_DEGRADED, response.get(2, TimeUnit.SECONDS).status());
        assertEquals("TimeoutException", response.join().clusterA().errorType());
    }
    @Test void bothFailuresAreUnknownAndNeverRejected() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); a.next(); a.errorNext(new TimeoutException());
        b.next(); b.errorNext(new TimeoutException()); assertEquals(UNKNOWN, response.get(2, TimeUnit.SECONDS).status());
    }
    @Test void receiptLagEndsDegradedAndLateReceiptCannotChangeResult() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); var raw = a.next(); a.completeNext(); expire();
        var snapshot = response.get(2, TimeUnit.SECONDS); assertEquals(ACCEPTED_DEGRADED, snapshot.status());
        assertEquals(0, publisher.pendingRequests()); receipt(0, ack(raw, EVENT, 0, 3));
        assertEquals(snapshot, response.join()); assertTrue(b.history().isEmpty());
    }
    @Test void blockedResultCallbackCannotBlockAnotherRequestsFallbackOrDeadline() throws Exception {
        var left = new ControlledProducer();
        var right = new ControlledProducer();
        var callbackStarted = new CountDownLatch(1);
        var releaseCallback = new CountDownLatch(1);
        var config = new PublishConfig("events", Duration.ofSeconds(2), 2, 128,
                Duration.ofMillis(200), Duration.ofMillis(500));
        try (var live = new RoutedKafkaPublisher(config, left, right, System::nanoTime)) {
            try {
                var callback = live.send(EVENT).thenAccept(result -> {
                    assertEquals(ACCEPTED_DEGRADED, result.status());
                    callbackStarted.countDown();
                    try {
                        assertTrue(releaseCallback.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(interrupted);
                    }
                });
                left.next();
                left.completeNext();
                assertTrue(callbackStarted.await(4, TimeUnit.SECONDS));

                var next = live.send(new Event("event-2", "kafka", new byte[] {4})).toCompletableFuture();
                left.next();
                assertEquals(0, right.next().partition());
                right.completeNext();
                var result = next.get(3, TimeUnit.SECONDS);
                assertEquals(ACCEPTED_DEGRADED, result.status());
                assertEquals(PublishResult.Evidence.DIRECT_RAW_ACK, result.clusterB().evidence());
                assertFalse(callback.toCompletableFuture().isDone());
                assertEquals(1, live.pendingRequests());
                left.completeNext();
                assertEquals(0, live.pendingRequests());
                assertEquals(result, next.join());

                releaseCallback.countDown();
                callback.toCompletableFuture().get(2, TimeUnit.SECONDS);
            } finally {
                releaseCallback.countDown();
            }
        }
    }
    @Test void pendingNativeWritesRetainCapacityAfterResponseAndLateAcksCannotChangeIt() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); a.next(); fallback(); b.next(); expire();
        var snapshot = response.get(2, TimeUnit.SECONDS); assertEquals(UNKNOWN, snapshot.status());
        for (int i=0;i<100;i++) { assertEquals(REJECTED, publisher.send(EVENT).toCompletableFuture().join().status()); }
        a.completeNext(); assertEquals(1, publisher.pendingRequests()); b.completeNext();
        assertEquals(0, publisher.pendingRequests()); assertEquals(snapshot, response.join());
    }
    @Test void unresponsivePreferredClusterIsBypassedAndProbedWithoutExhaustingAdmission() throws Exception {
        var left = new ControlledProducer();
        var right = new ControlledProducer();
        var config = new PublishConfig("events", TIMEOUT, 3, 128, Duration.ofMillis(200));
        try (var live = new RoutedKafkaPublisher(config, left, right, clock::get)) {
            live.observe(0, AB); live.observe(1, BA);
            var stuck = live.send(EVENT).toCompletableFuture(); left.next();
            var waitingForReceipt = live.send(new Event("b-raw", "hello", new byte[] {1})).toCompletableFuture();
            right.next(); right.completeNext();
            assertFalse(waitingForReceipt.isDone());
            clock.set(Duration.ofSeconds(1).toNanos()); live.expirePending();
            right.next(); right.completeNext();
            assertEquals(ACCEPTED_DEGRADED, waitingForReceipt.get(2, TimeUnit.SECONDS).status());

            for (int i = 0; i < 20; i++) {
                var bypassed = live.send(new Event("bypass-" + i, "kafka", new byte[] {2})).toCompletableFuture();
                assertEquals(0, right.next().partition()); right.completeNext();
                assertEquals(ACCEPTED_DEGRADED, bypassed.get(2, TimeUnit.SECONDS).status());
                assertEquals(1, live.pendingRequests(), "only the original unresolved write may hold capacity");
            }
            assertEquals(1, left.history().size());

            clock.set(Duration.ofSeconds(31).toNanos()); live.expirePending(); stuck.get(2, TimeUnit.SECONDS);
            live.send(new Event("probe", "kafka", new byte[] {3})); left.next();
            live.send(new Event("not-a-probe", "kafka", new byte[] {4})); right.next(); right.completeNext();
            assertEquals(2, left.history().size(), "one request probes per retry window");

            left.completeNext(); left.completeNext();
            live.send(new Event("recovered", "kafka", new byte[] {5})); left.next();
        }
    }
    @Test void readyConfirmationReaderEndsPreferredClusterBypass() throws Exception {
        publisher.send(EVENT); a.next(); fallback(); b.next(); expire();
        a.errorNext(new TimeoutException()); b.completeNext();
        publisher.observe(1, BA);
        publisher.send(new Event("after-recovery", "kafka", new byte[] {1})); a.next();
    }
    @Test void callbackAtDeadlineIsNotEvidenceEvenBeforeTimerRuns() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); a.next(); fallback(); b.next();
        clock.set(TIMEOUT.toNanos()); a.completeNext(); b.completeNext();
        assertEquals(UNKNOWN, response.get(2, TimeUnit.SECONDS).status());
    }
    @Test void ackBeforeDeadlineCountsButAckAtDeadlineDoesNot() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); a.next(); fallback(); b.next();
        clock.set(TIMEOUT.toNanos()-1); a.completeNext(); clock.incrementAndGet(); b.completeNext();
        assertEquals(ACCEPTED_DEGRADED, response.get(2, TimeUnit.SECONDS).status());
    }
    @Test void invalidReceiptsAndPreviousAttemptAreNeverReused() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); var raw = a.next(); a.completeNext();
        var valid = ack(raw, EVENT, 0, 4);
        for (var invalid : List.of(
                new ReplicationAck(valid.attempt(), "wrong", valid.hash(), 0, A, 0, B, 4),
                new ReplicationAck(valid.attempt(), EVENT.eventId(), new byte[32], 0, A, 0, B, 4),
                new ReplicationAck(valid.attempt(), EVENT.eventId(), valid.hash(), 1, A, 0, B, 4),
                new ReplicationAck(valid.attempt(), EVENT.eventId(), valid.hash(), 0, A, 2, B, 4),
                new ReplicationAck(valid.attempt(), EVENT.eventId(), valid.hash(), 0, new LogIdentity("a", "old"), 0, B, 4),
                new ReplicationAck(valid.attempt(), EVENT.eventId(), valid.hash(), 0, A, 0, new LogIdentity("b", "old"), 4))) {
            receipt(0, invalid); assertFalse(response.isDone());
        }
        assertEquals(6, publisher.status().invalidAcknowledgements()); expire(); response.get(2, TimeUnit.SECONDS);
        var retry = publisher.send(EVENT).toCompletableFuture(); a.next(); a.completeNext(); receipt(0, valid);
        assertFalse(retry.isDone()); publisher.close();
    }
    @Test void missingReaderGenerationAllowsInputButCannotConfirmReplicaEvidence() throws Exception {
        publisher.observe(0, null); var response = publisher.send(EVENT).toCompletableFuture();
        var raw = a.next(); a.completeNext();
        var result = response.get(2, TimeUnit.SECONDS);
        assertEquals(ACCEPTED_DEGRADED, result.status());
        assertEquals(PublishResult.Evidence.DIRECT_RAW_ACK, result.clusterA().evidence());
        assertEquals(0, publisher.pendingRequests());
        assertTrue(b.history().isEmpty());
        receipt(0, ack(raw, EVENT, 0, 4)); expire();
        assertEquals(result, response.join());
    }
    @Test void fallbackAckResolvesDegradedImmediatelyWhenPeerReaderIsUnavailableWhileRetainingPermit() throws Exception {
        publisher.observe(0, null);
        publisher.observe(1, null);
        var response = publisher.send(EVENT).toCompletableFuture();
        a.next();
        fallback();
        b.next();
        b.completeNext();
        var result = response.get(2, TimeUnit.SECONDS);
        assertEquals(ACCEPTED_DEGRADED, result.status());
        assertEquals(PublishResult.Delivery.UNCONFIRMED, result.clusterA().delivery());
        assertEquals(PublishResult.Evidence.DIRECT_RAW_ACK, result.clusterB().evidence());
        assertEquals(1, publisher.pendingRequests(), "permit must remain held until preferred send settles");
        a.completeNext();
        assertEquals(0, publisher.pendingRequests());
        assertEquals(result, response.join());
    }
    @Test void fallbackAckWaitsForSecondDirectAckWhenBothReadersAreReady() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture();
        a.next();
        fallback();
        b.next();
        b.completeNext();
        assertFalse(response.isDone(), "must wait for preferred ACK or replica confirmation when generations exist");
        a.completeNext();
        var result = response.get(2, TimeUnit.SECONDS);
        assertEquals(CONFIRMED, result.status());
        assertEquals(PublishResult.Evidence.DIRECT_RAW_ACK, result.clusterA().evidence());
        assertEquals(PublishResult.Evidence.DIRECT_RAW_ACK, result.clusterB().evidence());
        assertEquals(0, publisher.pendingRequests());
    }
    @Test void shortDeadlinePublishCancelsTimersCleanlyUnderConcurrentSends() throws Exception {
        var left = new ControlledProducer();
        var right = new ControlledProducer();
        var fast = new PublishConfig("events", Duration.ofMillis(10), 16, 128,
                Duration.ofMillis(200), Duration.ofMillis(3));
        try (var concurrent = new RoutedKafkaPublisher(fast, left, right, System::nanoTime)) {
            concurrent.observe(0, AB);
            concurrent.observe(1, BA);
            var futures = new java.util.ArrayList<CompletableFuture<PublishResult>>();
            for (int i = 0; i < 16; i++) {
                futures.add(concurrent.send(new Event("fast-" + i, "kafka", new byte[] {1})).toCompletableFuture());
            }
            for (var future : futures) {
                var result = future.get(2, TimeUnit.SECONDS);
                assertEquals(UNKNOWN, result.status());
            }
            while (!left.history().isEmpty() && left.completeNext()) { }
            while (!right.history().isEmpty() && right.completeNext()) { }
            long waitUntil = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            while (concurrent.pendingRequests() > 0 && System.nanoTime() < waitUntil) {
                Thread.sleep(10);
            }
            assertEquals(0, concurrent.pendingRequests());
        }
    }
    @Test void readerConfigPropagatesCustomMaxEventBytes() {
        var custom = new PublishConfig("events", Duration.ofSeconds(5), 16, 2_000_000, Duration.ofSeconds(5));
        assertEquals(2_000_000, RoutedKafkaPublisher.readerConfig(custom).maxEventBytes());
    }
    @Test void matchingPendingCheckIdentifiesOnlyActiveAttemptReceipts() throws Exception {
        var unrelated = new ConsumerRecord<>("ack", 0, 0, EventCodec.uuid(UUID.randomUUID()), new byte[] {1});
        var malformed = new ConsumerRecord<>("ack", 0, 1, new byte[] {1, 2}, new byte[] {1});
        assertFalse(publisher.hasMatchingPending(List.of(unrelated, malformed)));
        var response = publisher.send(EVENT).toCompletableFuture();
        var raw = a.next();
        var matchingRecord = ack(raw, EVENT, 0, 5).record("ack");
        var matching = new ConsumerRecord<>("ack", matchingRecord.partition(), 2, matchingRecord.key(), matchingRecord.value());
        assertFalse(publisher.hasMatchingPending(List.of(unrelated, malformed)));
        assertTrue(publisher.hasMatchingPending(List.of(unrelated, matching)));
        a.completeNext();
        receipt(0, ack(raw, EVENT, 0, 5));
        assertEquals(CONFIRMED, response.get(2, TimeUnit.SECONDS).status());
        assertFalse(publisher.hasMatchingPending(List.of(matching)));
    }
    @Test void acknowledgementReaderStartsAtEndResumesSameGenerationAndResetsOnRecreatedTopic() {
        var p0 = new org.apache.kafka.common.TopicPartition("ack", 0);
        var p1 = new org.apache.kafka.common.TopicPartition("ack", 1);
        var beginnings = Map.of(p0, 10L, p1, 20L);
        var ends = Map.of(p0, 50L, p1, 60L);
        assertEquals(ends, AcknowledgementReader.initialOffsets(A, null, Map.of(), beginnings, ends));
        assertEquals(Map.of(p0, 10L, p1, 45L), AcknowledgementReader.initialOffsets(A, A, Map.of(p0, 5L, p1, 45L), beginnings, ends));
        assertEquals(Map.of(p0, 50L, p1, 60L), AcknowledgementReader.initialOffsets(A, A, Map.of(p0, 99L), beginnings, ends));
        assertEquals(beginnings, AcknowledgementReader.initialOffsets(B, A, Map.of(p0, 40L, p1, 45L), beginnings, ends));
    }
    @Test void directAcksWithoutIndependentNativeIdentitiesCannotClaimTwoStores() throws Exception {
        publisher.observe(1, new AcknowledgementReader.Generation(A, B));
        var response = publisher.send(EVENT).toCompletableFuture(); a.next(); fallback(); b.next();
        a.completeNext(); b.completeNext();
        assertEquals(ACCEPTED_DEGRADED, response.get(2, TimeUnit.SECONDS).status());
        assertTrue(response.join().reason().contains("distinct native log identities"));
    }
    @Test void metadataBlockingCannotBlockFallbackOrStartAnExpiredWrite() throws Exception {
        a.blockMetadata = true; var response = publisher.send(EVENT).toCompletableFuture();
        assertTrue(a.metadataEntered.await(2, TimeUnit.SECONDS)); fallback(); b.next(); b.completeNext(); expire();
        assertEquals(ACCEPTED_DEGRADED, response.get(2, TimeUnit.SECONDS).status());
        a.unblock.countDown(); assertTrue(a.metadataReturned.await(2, TimeUnit.SECONDS)); publisher.close();
        assertTrue(a.history().isEmpty());
    }
    @Test void topologyFailureStillAllowsOtherSide() throws Exception {
        a.wrongTopology = true; var response = publisher.send(EVENT).toCompletableFuture();
        b.next(); b.completeNext(); expire(); assertTrue(a.history().isEmpty());
        assertEquals(ACCEPTED_DEGRADED, response.get(2, TimeUnit.SECONDS).status());
        assertEquals("IllegalStateException", response.join().clusterA().errorType());
    }
    @Test void synchronousSendFailureCannotBlockFallback() throws Exception {
        a.sendException = new IllegalStateException("broken client");
        var response = publisher.send(EVENT).toCompletableFuture(); b.next(); b.completeNext(); expire();
        assertEquals(ACCEPTED_DEGRADED, response.get(2, TimeUnit.SECONDS).status());
        assertTrue(a.history().isEmpty());
    }
    @Test void closeResolvesPendingConservativelyAndPrewriteRejectionsSendNothing() throws Exception {
        assertEquals(REJECTED, publisher.send(new Event("large", "key", new byte[128])).toCompletableFuture().join().status());
        assertTrue(a.history().isEmpty()); assertTrue(b.history().isEmpty());
        var response = publisher.send(EVENT).toCompletableFuture(); a.next(); a.completeNext(); publisher.close();
        assertEquals(ACCEPTED_DEGRADED, response.get(2, TimeUnit.SECONDS).status());
        assertEquals(REJECTED, publisher.send(EVENT).toCompletableFuture().join().status());
        assertTrue(a.closed()); assertTrue(b.closed()); assertEquals(0, publisher.pendingRequests());
    }
    @Test void callerCancellationCannotReleaseSdkCapacity() throws Exception {
        var response = publisher.send(EVENT).toCompletableFuture(); var raw = a.next(); response.cancel(false);
        assertEquals(1, publisher.pendingRequests()); assertEquals(REJECTED, publisher.send(EVENT).toCompletableFuture().join().status());
        a.completeNext(); receipt(0, ack(raw, EVENT, 0, 1)); assertEquals(0, publisher.pendingRequests());
    }
    @Test void nativeConfigCannotWeakenAcknowledgementsOrModifyRecords() {
        var supplied = Map.<String,Object>of("bootstrap.servers", "a:9092", "acks", "0", "enable.idempotence", false, "sasl.mechanism", "PLAIN");
        var effective = RoutedKafkaPublisher.producerProperties(PublishConfig.defaults("events"), supplied);
        assertEquals("all", effective.get("acks")); assertEquals(true, effective.get("enable.idempotence"));
        assertEquals("PLAIN", effective.get("sasl.mechanism")); assertEquals("0", supplied.get("acks"));
        for (String key : List.of("transactional.id", "interceptor.classes", "partitioner.class")) {
            assertThrows(IllegalArgumentException.class, () -> RoutedKafkaPublisher.producerProperties(
                    PublishConfig.defaults("events"), Map.of("bootstrap.servers", "a:9092", key, "custom")));
        }
    }
    @Test void concurrentAdmissionRejectsBeforeEitherRawWrite() throws Exception {
        var left = new ControlledProducer(); var right = new ControlledProducer();
        try (var bounded = new RoutedKafkaPublisher(new PublishConfig("events", TIMEOUT, 4, 128, Duration.ofMillis(200)),
                left, right, clock::get); var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var start = new CountDownLatch(1); var tasks = new java.util.ArrayList<Future<CompletableFuture<PublishResult>>>();
            for (int i=0;i<40;i++) { int id=i; tasks.add(callers.submit(() -> { start.await();
                return bounded.send(new Event("id-"+id, "kafka", new byte[]{1})).toCompletableFuture(); })); }
            start.countDown(); var responses = new java.util.ArrayList<CompletableFuture<PublishResult>>();
            for (var task : tasks) { responses.add(task.get(2, TimeUnit.SECONDS)); }
            assertEquals(4, bounded.pendingRequests());
            for (int i=0;i<4;i++) { left.next(); left.completeNext(); }
            assertTrue(right.history().isEmpty()); clock.set(TIMEOUT.toNanos()); bounded.expirePending();
            assertEquals(4, responses.stream().map(CompletableFuture::join).filter(r -> r.status()==ACCEPTED_DEGRADED).count());
            assertEquals(36, responses.stream().map(CompletableFuture::join).filter(r -> r.status()==REJECTED).count());
        }
    }

    @Test void fourPartitionRoutingUsesParityForPreferredClusterAndFallbackSamePartition() throws Exception {
        var left = new ControlledProducer(4);
        var right = new ControlledProducer(4);
        var genAB = new AcknowledgementReader.Generation(A, B, 4);
        var genBA = new AcknowledgementReader.Generation(B, A, 4);
        try (var pub = new RoutedKafkaPublisher(new PublishConfig("events", TIMEOUT, 4, 128, Duration.ofMillis(200)),
                left, right, clock::get)) {
            pub.observe(0, genAB);
            pub.observe(1, genBA);
            Event p2 = eventForPartition(2, 4);
            Event p3 = eventForPartition(3, 4);

            // Partition 2 (even) prefers Cluster A, confirms via replication ACK on partition 2.
            var res2 = pub.send(p2).toCompletableFuture();
            var raw2 = left.next();
            assertEquals(2, raw2.partition());
            left.completeNext();
            var ack2 = ackFor(raw2, p2, 2, 0, 5);
            var rec2 = ack2.record("ack");
            pub.receipt(0, new ConsumerRecord<>(rec2.topic(), rec2.partition(), 0, rec2.key(), rec2.value()), genAB);
            var out2 = res2.get(2, TimeUnit.SECONDS);
            assertEquals(CONFIRMED, out2.status());
            assertEquals(2, out2.partition());
            assertTrue(right.history().isEmpty());

            // Partition 3 (odd) prefers Cluster B; on failure it falls back to Cluster A on the same partition 3.
            var res3 = pub.send(p3).toCompletableFuture();
            var raw3B = right.next();
            assertEquals(3, raw3B.partition());
            right.errorNext(new TimeoutException());
            var raw3A = left.next();
            assertEquals(3, raw3A.partition());
            left.completeNext();
            var ack3 = ackFor(raw3A, p3, 3, 0, 9);
            var rec3 = ack3.record("ack");
            pub.receipt(0, new ConsumerRecord<>(rec3.topic(), rec3.partition(), 0, rec3.key(), rec3.value()), genAB);
            var out3 = res3.get(2, TimeUnit.SECONDS);
            assertEquals(CONFIRMED, out3.status());
            assertEquals(3, out3.partition());
        }
    }

    @Test void oddOrMismatchedPartitionCountsAreRejectedDuringDispatch() throws Exception {
        // Odd partition count (3) rejected on both clusters -> UNKNOWN.
        var oddA = new ControlledProducer(3);
        var oddB = new ControlledProducer(3);
        try (var pub = new RoutedKafkaPublisher(new PublishConfig("events", TIMEOUT, 2, 128, Duration.ofMillis(200)),
                oddA, oddB, clock::get)) {
            var res = pub.send(EVENT).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(UNKNOWN, res.status());
            assertTrue(oddA.history().isEmpty());
            assertTrue(oddB.history().isEmpty());
        }
        // Mismatched partition count (4 on A, 2 on B): fallback to B is rejected when A fails after resolving 4.
        var fourA = new ControlledProducer(4);
        var twoB = new ControlledProducer(2);
        try (var pub = new RoutedKafkaPublisher(new PublishConfig("events", TIMEOUT, 2, 128, Duration.ofMillis(200)),
                fourA, twoB, clock::get)) {
            Event p2 = eventForPartition(2, 4);
            var res = pub.send(p2).toCompletableFuture();
            fourA.next();
            fourA.errorNext(new TimeoutException());
            var out = res.get(2, TimeUnit.SECONDS);
            assertEquals(UNKNOWN, out.status());
            assertTrue(twoB.history().isEmpty());
        }
    }

    @Test void metricsListenerObservesPublishOutcomesAndThrowingListenerCannotBreakPublisher() throws Exception {
        var left = new ControlledProducer();
        var right = new ControlledProducer();
        var observed = new java.util.concurrent.CopyOnWriteArrayList<PublishResult.Status>();
        io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener throwing =
                new io.github.keemgdeok.kafkaactiveactive.metrics.SdkMetricsListener() {
                    @Override public void onPublishCompleted(String topic, PublishResult result, Duration latency) {
                        assertEquals("events", topic);
                        assertFalse(latency.isNegative());
                        observed.add(result.status());
                        throw new RuntimeException("user metrics failure");
                    }
                };
        try (var pub = new RoutedKafkaPublisher(new PublishConfig("events", TIMEOUT, 2, 64, Duration.ofMillis(200)),
                left, right, clock::get, throwing)) {
            pub.observe(0, AB);
            pub.observe(1, BA);
            // Oversized custom header rejected before any native write.
            var oversized = new Event("evt-big", "kafka", new byte[] {1},
                    Map.of("x-pad", new byte[64]));
            var rej = pub.send(oversized).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(REJECTED, rej.status());
            assertTrue(left.history().isEmpty());

            // Normal CONFIRMED publish completes cleanly even when listener throws.
            var res = pub.send(EVENT).toCompletableFuture();
            var raw = left.next();
            left.completeNext();
            var ack = ack(raw, EVENT, 0, 5);
            var rec = ack.record("ack");
            pub.receipt(0, new ConsumerRecord<>(rec.topic(), rec.partition(), 0, rec.key(), rec.value()), AB);
            assertEquals(CONFIRMED, res.get(2, TimeUnit.SECONDS).status());
            assertEquals(0, pub.pendingRequests());
            assertEquals(List.of(REJECTED, CONFIRMED), observed);
        }
    }

    private static Event eventForPartition(int targetPartition, int partitionCount) {
        for (int i = 0; i < 200; i++) {
            var candidate = new Event("evt-p" + targetPartition + "-" + i, "key-" + i, new byte[] {1, 2});
            if (candidate.partition(partitionCount) == targetPartition) {
                return candidate;
            }
        }
        throw new AssertionError("could not find key for partition " + targetPartition);
    }

    private static ReplicationAck ackFor(ProducerRecord<byte[], byte[]> raw, Event event, int partition,
                                         long from, long to) {
        var bytes = ByteBuffer.wrap(raw.headers().lastHeader(EventCodec.ATTEMPT_HEADER).value());
        var id = new UUID(bytes.getLong(), bytes.getLong());
        return new ReplicationAck(id, event.eventId(), EventCodec.hash(event.key(), event.payload()),
                partition, A, from, B, to);
    }
    private void fallback() { clock.set(Duration.ofSeconds(1).toNanos()); publisher.expirePending(); }
    private void expire() { clock.set(TIMEOUT.toNanos()); publisher.expirePending(); }
    private static ReplicationAck ack(ProducerRecord<byte[],byte[]> raw, Event event, long from, long to) {
        var bytes = ByteBuffer.wrap(raw.headers().lastHeader(EventCodec.ATTEMPT_HEADER).value());
        var id = new UUID(bytes.getLong(), bytes.getLong());
        boolean a = event.partition()==0;
        return new ReplicationAck(id, event.eventId(), EventCodec.hash(event.key(),event.payload()), event.partition(), a?A:B, from, a?B:A, to);
    }
    private void receipt(int side, ReplicationAck ack) {
        var record = ack.record("ack");
        publisher.receipt(side, new ConsumerRecord<>(record.topic(), record.partition(), 0, record.key(), record.value()), side==0?AB:BA);
    }
    private static final class ControlledProducer extends MockProducer<byte[], byte[]> {
        private final LinkedBlockingQueue<ProducerRecord<byte[], byte[]>> sends = new LinkedBlockingQueue<>();
        private final CountDownLatch metadataEntered = new CountDownLatch(1);
        private final CountDownLatch metadataReturned = new CountDownLatch(1);
        private final CountDownLatch unblock = new CountDownLatch(1);
        private volatile boolean blockMetadata;
        private volatile boolean wrongTopology;

        private ControlledProducer() {
            this(2);
        }

        private ControlledProducer(int partitionCount) {
            super(cluster(partitionCount), false, null, new ByteArraySerializer(), new ByteArraySerializer());
        }

        @Override
        public List<PartitionInfo> partitionsFor(String topic) {
            metadataEntered.countDown();
            if (blockMetadata) {
                try {
                    if (!unblock.await(3, TimeUnit.SECONDS)) {
                        throw new AssertionError("metadata was not released");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(failure);
                }
            }
            metadataReturned.countDown();
            var result = super.partitionsFor(topic);
            return wrongTopology ? result.subList(0, 1) : result;
        }

        @Override
        public synchronized Future<org.apache.kafka.clients.producer.RecordMetadata> send(
                ProducerRecord<byte[], byte[]> record, Callback callback) {
            var result = super.send(record, callback);
            sends.add(record);
            return result;
        }

        private ProducerRecord<byte[], byte[]> next() throws InterruptedException {
            var record = sends.poll(2, TimeUnit.SECONDS);
            assertNotNull(record, "native send was not called");
            return record;
        }

        private static Cluster cluster(int partitionCount) {
            Node node = new Node(1, "localhost", 9092);
            Node[] replicas = {node};
            var infos = new java.util.ArrayList<PartitionInfo>(partitionCount);
            for (int partition = 0; partition < partitionCount; partition++) {
                infos.add(new PartitionInfo("events", partition, node, replicas, replicas));
            }
            return new Cluster("test", List.of(node), infos, Set.of(), Set.of());
        }
    }
}
