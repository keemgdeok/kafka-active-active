package io.github.keemgdeok.kafkaactiveactive.consume;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.github.keemgdeok.kafkaactiveactive.publish.RoutedKafkaPublisher;
import io.github.keemgdeok.kafkaactiveactive.support.ReplicationFixture;
import io.github.keemgdeok.kafkaactiveactive.publish.Event;
import io.github.keemgdeok.kafkaactiveactive.publish.PublishConfig;
import io.github.keemgdeok.kafkaactiveactive.support.KafkaPair;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

@SuppressWarnings("try")
class ActiveKafkaConsumerIntegrationTest {
    private static final KafkaPair KAFKA = new KafkaPair("consumer-brokers");
    @BeforeAll static void start() { KAFKA.start(); }
    @AfterAll static void stop() throws Exception { KAFKA.close(); }

    @Test void completedIdBlocksHandlerAfterColdRestartEvenWhenInputOffsetsAreRewound() throws Exception {
        var settings = scenario();
        var event = event("one", (byte) 1);
        publish(settings, List.of(event, event));
        try (var consumer = consumer(settings)) {
            var batch = awaitBatch(consumer);
            assertEquals(1, batch.records().size());
            var result = consumer.commit(batch.processed()).toCompletableFuture().join();
            assertEquals(CommitResult.Status.CONFIRMED, result.status());
            assertEquals(Set.of("one"), result.locallyCompletedIds());
            assertEquals(Set.of("one"), result.peerConfirmedIds());
        }
        reset(settings, KAFKA.aProperties());
        try (var consumer = consumer(settings)) {
            awaitFiltered(consumer, 2);
            assertEquals(0, consumer.status().deliveredEvents());
        }
        try (var ledger = new CompletionLedger(settings, KAFKA.aProperties())) {
            assertEquals(1, ledger.replay(ledger.snapshot()).size());
        }
    }

    @Test void unfinishedEventIsDeliveredAgainAfterConsumerClosesWithoutCompletion() throws Exception {
        var settings = scenario();
        publish(settings, List.of(event("unfinished", (byte) 1)));
        try (var consumer = consumer(settings)) { assertEquals("unfinished", awaitBatch(consumer).records().getFirst().event().eventId()); }
        try (var consumer = consumer(settings)) {
            var batch = awaitBatch(consumer);
            assertEquals("unfinished", batch.records().getFirst().event().eventId());
            assertEquals(CommitResult.Status.CONFIRMED, consumer.commit(batch.processed()).toCompletableFuture().join().status());
        }
    }

    @Test void partialCommitRewindsUnfinishedRecordsAndDoesNotSkipTheirOffsets() throws Exception {
        var settings = scenario();
        publish(settings, List.of(event("one", (byte) 1), event("two", (byte) 2), event("three", (byte) 3)));
        try (var consumer = consumer(settings)) {
            var batch = awaitBatch(consumer);
            assertEquals(3, batch.records().size());
            assertThrows(IllegalStateException.class, () -> consumer.poll(Duration.ZERO));
            assertEquals(CommitResult.Status.CONFIRMED,
                    consumer.commit(batch.processedPrefix(1)).toCompletableFuture().join().status());
            assertEquals(1, offset(settings));
            var remaining = awaitBatch(consumer);
            assertEquals(List.of("two", "three"), remaining.records().stream().map(d -> d.event().eventId()).toList());
            assertThrows(IllegalArgumentException.class, () -> consumer.commit(batch.processed()));
            consumer.commit(remaining.processed()).toCompletableFuture().join();
            assertEquals(3, offset(settings));
        }
    }

    @Test void multiPartitionPartialFailureCommitsOnlyTheFinishedPartitionAndReplaysTheOther() throws Exception {
        var settings = scenario();
        var events = List.of(new Event("p0-one","kafka",new byte[]{1}), new Event("p0-two","kafka",new byte[]{2}),
                new Event("p1-one","hello",new byte[]{3}),new Event("p1-two","hello",new byte[]{4}));
        publish(settings,events);
        var first = new java.util.concurrent.atomic.AtomicInteger(-1);
        Set<String> completed;
        try (var consumer = new ActiveKafkaConsumer(settings,KAFKA.aProperties(),KAFKA.bProperties(),(partition,point) -> {
            if (point==ActiveKafkaConsumer.CommitPoint.LOCAL_COMMITTED) { first.compareAndSet(-1,partition); }
            if (point==ActiveKafkaConsumer.CommitPoint.OFFSETS_STAGED && first.get()!=-1 && first.get()!=partition) {
                throw new IllegalStateException("halt second partition before its commit");
            }
        })) {
            var batch=awaitBatch(consumer); assertEquals(4,batch.records().size());
            assertEquals(2,batch.records().stream().map(Batch.Delivery::partition).distinct().count());
            var result=consumer.commit(batch.processed()).toCompletableFuture().join();
            assertEquals(CommitResult.Status.UNKNOWN,result.status());
            completed=events.stream().filter(e -> e.partition()==first.get()).map(Event::eventId).collect(java.util.stream.Collectors.toSet());
            assertEquals(2,completed.size()); assertEquals(completed,result.locallyCompletedIds());
            assertTrue(result.peerConfirmedIds().isEmpty());
        }
        try (var admin=Admin.create(KAFKA.aProperties())) {
            var offsets=admin.listConsumerGroupOffsets(settings.groupId()).partitionsToOffsetAndMetadata().get(5,TimeUnit.SECONDS);
            assertEquals(2,offsets.get(new TopicPartition(settings.topic(),first.get())).offset());
            assertEquals(null,offsets.get(new TopicPartition(settings.topic(),1-first.get())),"unfinished partition offset skipped");
        }
        try (var consumer=consumer(settings)) {
            var remaining=awaitBatch(consumer);
            assertEquals(2,remaining.records().size());
            assertTrue(remaining.records().stream().noneMatch(d -> completed.contains(d.event().eventId())));
            assertEquals(CommitResult.Status.CONFIRMED,consumer.commit(remaining.processed()).toCompletableFuture().join().status());
            assertEquals(4,consumer.status().completedIds());
        }
        new CompletionReplicator(settings,KAFKA.aProperties(),KAFKA.bProperties()).runOnce();
        for(var properties:List.of(KAFKA.aProperties(),KAFKA.bProperties())) {
            try(var ledger=new CompletionLedger(settings,properties)) { assertEquals(4,ledger.replay(ledger.snapshot()).size()); }
        }
    }

    @Test void failureBeforeTransactionCommitLeavesNeitherCompletionNorCommittedInputOffset() throws Exception {
        var settings = scenario();
        publish(settings, List.of(event("one", (byte) 1)));
        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties(), (partition, point) -> {
            if (partition == 0 && point == ActiveKafkaConsumer.CommitPoint.OFFSETS_STAGED) {
                throw new IllegalStateException("fault before local commit");
            }
        })) {
            var result = consumer.commit(awaitBatch(consumer).processed()).toCompletableFuture().join();
            assertEquals(CommitResult.Status.UNKNOWN, result.status());
            assertThrows(IllegalStateException.class, () -> consumer.poll(Duration.ZERO));
        }
        assertEquals(-1, offset(settings));
        try (var consumer = consumer(settings)) {
            var batch = awaitBatch(consumer);
            try (var ledger = new CompletionLedger(settings, KAFKA.aProperties())) {
                assertEquals(0, ledger.replay(ledger.snapshot()).size());
            }
            assertEquals("one", batch.records().getFirst().event().eventId());
            consumer.commit(batch.processed()).toCompletableFuture().join();
        }
    }

    @Test void lostResponseAfterLocalCommitStillBlocksRedeliveryAndHistoryCanBeRepaired() throws Exception {
        var settings = scenario();
        publish(settings, List.of(event("one", (byte) 1)));
        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties(), (partition, point) -> {
            if (partition == 0 && point == ActiveKafkaConsumer.CommitPoint.LOCAL_COMMITTED) {
                throw new IllegalStateException("fault after local commit before response/cache/peer");
            }
        })) {
            assertEquals(CommitResult.Status.UNKNOWN,
                    consumer.commit(awaitBatch(consumer).processed()).toCompletableFuture().join().status());
        }
        assertEquals(1, offset(settings));
        var repaired = new CompletionReplicator(settings, KAFKA.aProperties(), KAFKA.bProperties()).runOnce();
        assertEquals(1, repaired.copiedToB());
        reset(settings, KAFKA.aProperties());
        try (var consumer = consumer(settings)) { awaitFiltered(consumer, 1); }
    }

    @Test void previousPartitionOwnerIsFencedByTheStableTransactionalIdentity() throws Exception {
        var settings = scenario();
        publish(settings, List.of(event("one", (byte) 1)));
        try (var old = consumer(settings)) {
            var batch = awaitBatch(old);
            try (var ledger = new CompletionLedger(settings, KAFKA.aProperties());
                 var replacement = ledger.transactionProducer(0)) {
                assertNotNull(replacement);
                assertEquals(CommitResult.Status.UNKNOWN, old.commit(batch.processed()).toCompletableFuture().join().status());
            }
        }
        try (var current = consumer(settings)) {
            var batch = awaitBatch(current);
            assertEquals("one", batch.records().getFirst().event().eventId());
            current.commit(batch.processed()).toCompletableFuture().join();
        }
    }

    @Test void peerOutageIsLocalSuccessAndReconciliationRequiresStoppedGroup() throws Exception {
        var settings = scenario();
        publish(settings, List.of(event("one", (byte) 1)));
        KAFKA.b.getDockerClient().pauseContainerCmd(KAFKA.b.getContainerId()).exec();
        try {
            try (var consumer = consumer(settings)) {
                var result = consumer.commit(awaitBatch(consumer).processed()).toCompletableFuture().join();
                assertEquals(CommitResult.Status.LOCAL_ONLY, result.status());
                assertEquals(Set.of("one"), result.locallyCompletedIds());
            }
        } finally { KAFKA.b.getDockerClient().unpauseContainerCmd(KAFKA.b.getContainerId()).exec(); }
        var replicator = new CompletionReplicator(settings, KAFKA.aProperties(), KAFKA.bProperties());
        assertEquals(1, replicator.runOnce().copiedToB());
        assertEquals(0, replicator.runOnce().copiedToB());
        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.bProperties(), KAFKA.aProperties())) {
            awaitFiltered(consumer, 1);
            assertThrows(IllegalStateException.class, replicator::runOnce);
        }
    }

    @Test void missingCompletionHistoryIsNotSilentlyReplacedWhenNativeOffsetsExist() throws Exception {
        var settings = scenario();
        publish(settings, List.of(event("one", (byte) 1)));
        try (var consumer = consumer(settings)) { consumer.commit(awaitBatch(consumer).processed()).toCompletableFuture().join(); }
        try (Admin admin = Admin.create(KAFKA.aProperties())) {
            admin.deleteTopics(List.of(settings.completionTopic())).all().get(10, TimeUnit.SECONDS);
        }
        try (var consumer = consumer(settings)) {
            Throwable failure = assertThrows(RuntimeException.class, () -> awaitBatch(consumer));
            while (failure.getCause() != null) { failure = failure.getCause(); }
            assertInstanceOf(IllegalStateException.class, failure);
            assertTrue(failure.getMessage().contains("missing/different completion history"));
            assertEquals(0, consumer.status().deliveredEvents());
        }
    }

    @Test void rapidCompletionTopicRecreationWaitsForFreshBrokerMetadata() throws Exception {
        var settings = scenario();
        String previous = null;
        try (Admin admin = Admin.create(KAFKA.aProperties())) {
            for (int iteration = 0; iteration < 10; iteration++) {
                try (var ledger = new CompletionLedger(settings, KAFKA.aProperties())) {
                    var boundary = ledger.snapshot();
                    org.junit.jupiter.api.Assertions.assertNotEquals(previous, boundary.topicId());
                    assertEquals(0, ledger.replay(boundary).size());
                    previous = boundary.topicId();
                }
                admin.deleteTopics(List.of(settings.completionTopic())).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test void completedIdWithChangedPayloadFailsBeforeHandlerAndDifferentGroupsRemainIndependent() throws Exception {
        var settings = scenario();
        publish(settings, List.of(event("one", (byte) 1)));
        try (var consumer = consumer(settings)) { consumer.commit(awaitBatch(consumer).processed()).toCompletableFuture().join(); }
        var other = new ConsumerSettings(settings.topic(), "other-" + UUID.randomUUID(), settings.operationTimeout(),
                100, 1_000, 1_000_000, 1_024);
        try (var consumer = new ActiveKafkaConsumer(other, KAFKA.bProperties(), KAFKA.aProperties())) {
            assertEquals("one", awaitBatch(consumer).records().getFirst().event().eventId());
        }
        publish(settings, List.of(event("one", (byte) 2)));
        try (var consumer = consumer(settings)) {
            assertThrows(IllegalStateException.class, () -> awaitBatch(consumer));
            assertEquals(0, consumer.status().deliveredEvents());
        }
    }

    @Test void restoredOldOffsetsCannotBeAppliedToARecreatedInputTopic() throws Exception {
        var settings = scenario();
        publish(settings, List.of(event("old", (byte) 1)));
        try (var consumer = consumer(settings)) { consumer.commit(awaitBatch(consumer).processed()).toCompletableFuture().join(); }
        OffsetAndMetadata oldOffset;
        try (Admin admin = Admin.create(KAFKA.aProperties())) {
            oldOffset = admin.listConsumerGroupOffsets(settings.groupId()).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS).get(new TopicPartition(settings.topic(), 0));
            assertNotNull(oldOffset);
            admin.deleteTopics(List.of(settings.topic())).all().get(10, TimeUnit.SECONDS);
            admin.createTopics(List.of(new org.apache.kafka.clients.admin.NewTopic(settings.topic(), 2, (short) 1)
                    .configs(Map.of("retention.ms", "-1", "retention.bytes", "-1"))))
                    .all().get(10, TimeUnit.SECONDS);
        }
        publish(settings, List.of(event("new-0", (byte) 2), event("new-1", (byte) 3)));
        try (Admin admin = Admin.create(KAFKA.aProperties())) {
            admin.alterConsumerGroupOffsets(settings.groupId(), Map.of(new TopicPartition(settings.topic(), 0), oldOffset))
                    .all().get(10, TimeUnit.SECONDS);
        }
        try (var consumer = consumer(settings)) {
            Throwable failure = assertThrows(RuntimeException.class, () -> awaitBatch(consumer));
            while (failure.getCause() != null) { failure = failure.getCause(); }
            assertTrue(failure.getMessage().contains("missing/different completion history"));
            assertEquals(0, consumer.status().deliveredEvents());
        }
    }

    @Test void coldReplayUsesDedicatedReplayTimeoutAndHandlesMultiThousandMarkerHistory() throws Exception {
        String topic = "replay-" + UUID.randomUUID();
        KAFKA.createTopic(topic);
        String group = "group-" + UUID.randomUUID();
        int seededMarkers = 2_500;
        var baseSettings = new ConsumerSettings(topic, group, Duration.ofSeconds(1), 10,
                10_000, 16L * 1024 * 1024, 1_024, Duration.ofSeconds(30));

        var completedEvent = event("done-0", (byte) 1);
        var freshEvent = event("fresh-0", (byte) 2);
        publish(baseSettings, List.of(completedEvent, freshEvent));

        try (var ledger = new CompletionLedger(baseSettings, KAFKA.aProperties());
             var producer = new org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]>(
                     io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.writer(
                             KAFKA.aProperties(), Duration.ofSeconds(10), 1_024))) {
            var completedHash = io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.hash(
                    completedEvent.key(), completedEvent.payload());
            producer.send(new CompletionMarker(completedEvent.eventId(), completedEvent.partition(), completedHash)
                    .record(baseSettings.completionTopic()));
            for (int i = 1; i < seededMarkers; i++) {
                int partition = i % 2;
                var hash = io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.hash(
                        "k-" + i, new byte[] {(byte) i});
                producer.send(new CompletionMarker("hist-" + i, partition, hash)
                        .record(baseSettings.completionTopic()));
            }
            producer.flush();

            var boundary = ledger.snapshot();
            long alreadyElapsed = System.nanoTime() - 1;
            var expired = assertThrows(IllegalStateException.class,
                    () -> ledger.replay(boundary, Set.of(0, 1), alreadyElapsed));
            assertTrue(expired.getMessage().contains("completion replay deadline elapsed"));
        }

        try (var consumer = new ActiveKafkaConsumer(baseSettings, KAFKA.aProperties(), KAFKA.bProperties())) {
            var batch = awaitBatch(consumer);
            assertEquals(List.of(freshEvent.eventId()),
                    batch.records().stream().map(d -> d.event().eventId()).toList());
            assertEquals(seededMarkers, consumer.status().completedIds());
            assertEquals(1, consumer.status().filteredRecords());
            assertEquals(CommitResult.Status.CONFIRMED,
                    consumer.commit(batch.processed()).toCompletableFuture().join().status());
        }

        var reconciled = new CompletionReplicator(baseSettings, KAFKA.aProperties(), KAFKA.bProperties()).runOnce();
        assertEquals(seededMarkers + 1, reconciled.completedIds());
        assertEquals(seededMarkers, reconciled.copiedToB());
    }

    @Test void skippingManyCompletedRecordsCoalescesEmptyTransactionsAndAdvancesOffsets() throws Exception {
        String topic = "skip-coalesce-" + UUID.randomUUID();
        KAFKA.createTopic(topic);
        String group = "group-" + UUID.randomUUID();
        int skippedCount = 500;
        var settings = new ConsumerSettings(topic, group, Duration.ofSeconds(5), 25,
                10_000, 16L * 1024 * 1024, 1_024, Duration.ofSeconds(30));

        try (var ledger = new CompletionLedger(settings, KAFKA.aProperties());
             var producer = new org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]>(
                     io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.writer(
                             KAFKA.aProperties(), Duration.ofSeconds(10), 1_024))) {
            for (int i = 0; i < skippedCount; i++) {
                String key = (i % 2 == 0) ? "kafka" : "hello";
                var event = new Event("skip-" + i, key, new byte[] {(byte) i});
                producer.send(io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.raw(topic, event, UUID.randomUUID()));
                var hash = io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.hash(event.key(), event.payload());
                producer.send(new CompletionMarker(event.eventId(), event.partition(), hash)
                        .record(settings.completionTopic()));
            }
            producer.flush();
        }

        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties())) {
            awaitFiltered(consumer, skippedCount);
            assertEquals(0, consumer.status().deliveredEvents());
            // Flush on tail idle poll or close should commit in at most 2 partition transactions (not 40+)
            assertTrue(consumer.poll(Duration.ofMillis(100)).isEmpty());
            assertTrue(consumer.skipCommitTransactions() <= 2,
                    () -> "expected coalesced skip commits, got " + consumer.skipCommitTransactions());

            var fresh = new Event("fresh-after-skip", "kafka", new byte[] {99});
            try (var producer = new org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]>(
                    io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.writer(
                            KAFKA.aProperties(), Duration.ofSeconds(10), 1_024))) {
                producer.send(io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.raw(topic, fresh, UUID.randomUUID()))
                        .get(10, TimeUnit.SECONDS);
            }
            var batch = awaitBatch(consumer);
            assertEquals(List.of(fresh.eventId()), batch.records().stream().map(d -> d.event().eventId()).toList());
            assertEquals(CommitResult.Status.CONFIRMED,
                    consumer.commit(batch.processed()).toCompletableFuture().join().status());
        }

        try (Admin admin = Admin.create(KAFKA.aProperties())) {
            var offsets = admin.listConsumerGroupOffsets(settings.groupId()).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            assertEquals(251L, offsets.get(new TopicPartition(topic, 0)).offset());
            assertEquals(250L, offsets.get(new TopicPartition(topic, 1)).offset());
        }
    }

    @Test void emptyBatchCommitFailureWhileFlushingSkippedOffsetsReturnsUnknownAndMarksTerminal() throws Exception {
        String topic = "skip-fail-" + UUID.randomUUID();
        KAFKA.createTopic(topic);
        var settings = new ConsumerSettings(topic, "group-" + UUID.randomUUID(), Duration.ofSeconds(5), 25,
                1_000, 1_000_000, 1_024);

        try (var ledger = new CompletionLedger(settings, KAFKA.aProperties());
             var producer = new org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]>(
                     io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.writer(
                             KAFKA.aProperties(), Duration.ofSeconds(10), 1_024))) {
            for (int i = 0; i < 10; i++) {
                var event = event("done-" + i, (byte) i);
                producer.send(io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.raw(topic, event, UUID.randomUUID()));
                var hash = io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.hash(event.key(), event.payload());
                producer.send(new CompletionMarker(event.eventId(), event.partition(), hash)
                        .record(settings.completionTopic()));
            }
            producer.flush();
        }

        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties(),
                (partition, point) -> {
                    if (point == ActiveKafkaConsumer.CommitPoint.OFFSETS_STAGED) {
                        throw new IllegalStateException("fail skipped offset commit");
                    }
                })) {
            Batch emptyWithPendingSkip = null;
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (consumer.status().filteredRecords() < 10 && System.nanoTime() < deadline) {
                emptyWithPendingSkip = consumer.poll(Duration.ofMillis(200));
                assertTrue(emptyWithPendingSkip.isEmpty());
            }
            assertEquals(10, consumer.status().filteredRecords());
            var commit = consumer.commit(emptyWithPendingSkip.processed()).toCompletableFuture().join();
            assertEquals(CommitResult.Status.UNKNOWN, commit.status());
            assertTrue(commit.locallyCompletedIds().isEmpty());
            assertThrows(IllegalStateException.class, () -> consumer.poll(Duration.ZERO));
        }

        try (var reopened = consumer(settings)) {
            awaitFiltered(reopened, 10);
            assertEquals(0, reopened.status().deliveredEvents());
        }
        assertEquals(10L, offset(settings));
    }

    @Test void partialCommitMergingSkippedPartitionAndFreshPartitionPreservesUncommittedOffset() throws Exception {
        String topic = "skip-merge-fail-" + UUID.randomUUID();
        KAFKA.createTopic(topic);
        var settings = new ConsumerSettings(topic, "group-" + UUID.randomUUID(), Duration.ofSeconds(5), 10,
                1_000, 1_000_000, 1_024);

        var skippedP1 = new Event("p1-done", "hello", new byte[] {1});
        var freshP0 = new Event("p0-fresh", "kafka", new byte[] {2});
        try (var ledger = new CompletionLedger(settings, KAFKA.aProperties());
             var producer = new org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]>(
                     io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.writer(
                             KAFKA.aProperties(), Duration.ofSeconds(10), 1_024))) {
            producer.send(io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.raw(topic, skippedP1, UUID.randomUUID()));
            var hash = io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.hash(skippedP1.key(), skippedP1.payload());
            producer.send(new CompletionMarker(skippedP1.eventId(), skippedP1.partition(), hash)
                    .record(settings.completionTopic()));
            producer.flush();
        }

        var firstCommitted = new java.util.concurrent.atomic.AtomicInteger(-1);
        try (var consumer = new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties(),
                (partition, point) -> {
                    if (point == ActiveKafkaConsumer.CommitPoint.LOCAL_COMMITTED) {
                        firstCommitted.compareAndSet(-1, partition);
                    }
                    if (point == ActiveKafkaConsumer.CommitPoint.OFFSETS_STAGED
                            && firstCommitted.get() != -1 && firstCommitted.get() != partition) {
                        throw new IllegalStateException("fail second partition during merged commit");
                    }
                })) {
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (consumer.status().filteredRecords() < 1 && System.nanoTime() < deadline) {
                assertTrue(consumer.poll(Duration.ofMillis(200)).isEmpty());
            }
            assertEquals(1, consumer.status().filteredRecords());

            try (var producer = new org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]>(
                    io.github.keemgdeok.kafkaactiveactive.internal.KafkaAccess.writer(
                            KAFKA.aProperties(), Duration.ofSeconds(10), 1_024))) {
                producer.send(io.github.keemgdeok.kafkaactiveactive.internal.EventCodec.raw(topic, freshP0, UUID.randomUUID()))
                        .get(10, TimeUnit.SECONDS);
            }

            var batch = consumer.poll(Duration.ofSeconds(5));
            assertEquals(0, consumer.skipCommitTransactions(), "P1 skip offset must remain pending for merged commit");
            assertEquals(List.of(freshP0.eventId()), batch.records().stream().map(d -> d.event().eventId()).toList());
            var commit = consumer.commit(batch.processed()).toCompletableFuture().join();
            assertEquals(CommitResult.Status.UNKNOWN, commit.status());
            if (firstCommitted.get() == 0) {
                assertEquals(Set.of(freshP0.eventId()), commit.locallyCompletedIds());
            } else {
                assertTrue(commit.locallyCompletedIds().isEmpty());
            }
        }

        try (var reopened = consumer(settings)) {
            if (firstCommitted.get() == 1) {
                var remaining = awaitBatch(reopened);
                assertEquals(List.of(freshP0.eventId()), remaining.records().stream().map(d -> d.event().eventId()).toList());
                assertEquals(CommitResult.Status.CONFIRMED,
                        reopened.commit(remaining.processed()).toCompletableFuture().join().status());
            } else {
                awaitFiltered(reopened, 1);
                assertEquals(0, reopened.status().deliveredEvents());
            }
        }

        try (Admin admin = Admin.create(KAFKA.aProperties())) {
            var offsets = admin.listConsumerGroupOffsets(settings.groupId()).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            assertEquals(1L, offsets.get(new TopicPartition(topic, 0)).offset());
            assertEquals(1L, offsets.get(new TopicPartition(topic, 1)).offset());
        }
    }

    private static ConsumerSettings scenario() throws Exception {
        String topic = "consumer-" + UUID.randomUUID();
        KAFKA.createTopic(topic);
        return new ConsumerSettings(topic, "group-" + UUID.randomUUID(), Duration.ofSeconds(5),
                100, 1_000, 1_000_000, 1_024);
    }
    private static ActiveKafkaConsumer consumer(ConsumerSettings settings) {
        return new ActiveKafkaConsumer(settings, KAFKA.aProperties(), KAFKA.bProperties());
    }
    private static Event event(String id, byte value) { return new Event(id, "kafka", new byte[] {0, -1, value}); }
    private static void publish(ConsumerSettings settings, List<Event> events) throws Exception {
        try (var replication = ReplicationFixture.start(settings.topic(), KAFKA.aProperties(), KAFKA.bProperties());
             var publisher = ReplicationFixture.ready(RoutedKafkaPublisher.open(PublishConfig.defaults(settings.topic()), KAFKA.aProperties(), KAFKA.bProperties()))) {
            for (var event : events) {
                assertEquals(io.github.keemgdeok.kafkaactiveactive.publish.PublishResult.Status.CONFIRMED,
                        publisher.send(event).toCompletableFuture().get(10, TimeUnit.SECONDS).status());
            }
        }
    }
    private static Batch awaitBatch(ActiveKafkaConsumer consumer) {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (System.nanoTime() - deadline < 0) {
            Batch batch = consumer.poll(Duration.ofMillis(200));
            if (!batch.isEmpty()) { return batch; }
        }
        throw new AssertionError("batch not delivered: " + consumer.status());
    }
    private static void awaitFiltered(ActiveKafkaConsumer consumer, int count) {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (consumer.status().filteredRecords() < count && System.nanoTime() - deadline < 0) {
            assertTrue(consumer.poll(Duration.ofMillis(200)).isEmpty(), "completed event reached handler");
        }
        assertTrue(consumer.status().filteredRecords() >= count, consumer.status()::toString);
    }
    private static long offset(ConsumerSettings settings) throws Exception {
        try (Admin admin = Admin.create(KAFKA.aProperties())) {
            var value = admin.listConsumerGroupOffsets(settings.groupId()).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS).get(new TopicPartition(settings.topic(), 0));
            return value == null ? -1 : value.offset();
        }
    }
    private static void reset(ConsumerSettings settings, Map<String, Object> properties) throws Exception {
        try (var ledger = new CompletionLedger(settings, properties); Admin admin = Admin.create(properties)) {
            String metadata = "kaa-ledger=" + ledger.snapshot().topicId() + ";input=" + ledger.businessTopicId();
            admin.alterConsumerGroupOffsets(settings.groupId(), Map.of(
                    new TopicPartition(settings.topic(), 0), new OffsetAndMetadata(0, metadata),
                    new TopicPartition(settings.topic(), 1), new OffsetAndMetadata(0, metadata))).all().get(10, TimeUnit.SECONDS);
        }
    }
}
