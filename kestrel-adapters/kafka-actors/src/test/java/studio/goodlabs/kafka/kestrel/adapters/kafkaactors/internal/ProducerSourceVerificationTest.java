// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.kafka.common.protocol.ApiKeys;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Record;

/**
 * Source verification of the native producer operation kinds: each runs through {@link KafkaActorSession} (the real Kafka producer
 * inside it) against a {@link FakeBroker}, and is judged on what reached the fake peer and on the receipt the session reports.
 * These tests establish that the executor implements the kinds. They do not establish that admission lets a plan through, nor that
 * a distributed artifact ran one against a real backend.
 */
class ProducerSourceVerificationTest {
    private static Record record(String value) { return new Record(new Fixed(0), value, "k-" + value); }

    @Test @SourceVerifies({Open.class, Close.class, Produce.class})
    void produceSendsEachRecordAndReportsItsAcknowledgedOffset() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.producer("p", 1)), List.of(new Open("p"), new Close("p")))) {
            h.run(new Open("p"));
            var id = h.run(new Produce("p", List.of(record("a"), record("b")), 5_000));
            h.run(new Close("p"));
            assertEquals(List.of("a", "b"), h.producedValues());
            var produced = (ClientOperationReport.Produced) h.report(ClientOperationReport.class).receipts().stream()
                    .filter(r -> r.action().equals(id)).findFirst().orElseThrow();
            assertEquals("p", produced.actor());
            assertEquals(List.of("a", "b"), produced.acks().stream().map(ClientOperationReport.Ack::value).toList());
            assertTrue(produced.acks().stream().allMatch(a -> a.acknowledged() && a.partition() == 0 && a.offset() >= 41 && a.topic().equals(SourceHarness.TOPIC)),
                    String.valueOf(produced.acks()));
            assertTrue(h.broker.requests(ApiKeys.INIT_PRODUCER_ID).isEmpty(), "a plain producer holds no producer identity");
        }
    }

    @Test @SourceVerifies({QueueProduce.class, AwaitAcks.class})
    void queuedRecordsAreSentWithoutWaitingAndTheirAcknowledgementsAreReportedInOrderByAwaitAcks() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.producer("p", 1)), List.of(new Open("p"), new Close("p")))) {
            h.run(new Open("p"));
            h.run(new QueueProduce("p", List.of(record("a"), record("b"))));
            var id = h.run(new AwaitAcks("p", 5_000));
            h.run(new Close("p"));
            assertEquals(List.of("a", "b"), h.producedValues());
            var acknowledged = (ClientOperationReport.Produced) h.report(ClientOperationReport.class).receipts().stream()
                    .filter(r -> r.action().equals(id)).findFirst().orElseThrow();
            assertEquals(List.of("a", "b"), acknowledged.acks().stream().map(ClientOperationReport.Ack::value).toList());
            assertTrue(acknowledged.acks().stream().allMatch(c -> c.error().isEmpty() && c.partition() == 0 && c.offset() >= 41), String.valueOf(acknowledged));
        }
    }

    @Test @SourceVerifies(NoAcks.class)
    void noAcksReportsNoCompletionWhileTheBrokerHoldsItsAnswerAndTheCallbacksArriveOnceItIsReleased() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.producer("p", 1)), List.of(new Open("p"), new Close("p")))) {
            var release = new java.util.concurrent.CountDownLatch(1);
            h.broker.on(ApiKeys.PRODUCE, received -> {
                try { release.await(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
                return h.acknowledgeProduce(received);
            });
            h.run(new Open("p"));
            h.run(new QueueProduce("p", List.of(record("held"))));
            var id = h.run(new NoAcks("p", 300));
            release.countDown();
            h.run(new AwaitAcks("p", 5_000));
            h.run(new Close("p"));
            var quiet = (ControlLaneReport.Quiet) h.report(ControlLaneReport.class).receipts().stream()
                    .filter(r -> r.action().equals(id)).findFirst().orElseThrow();
            assertEquals(0, quiet.completions(), "the held Produce completed during the interval");
            assertTrue(quiet.elapsedNanos() > 0);
        }
    }

    @Test @SourceVerifies(ProduceAttempt.class)
    void aProduceAttemptReportsTheAcknowledgementAndARefusalWithTheKafkaCodeTheClientMapsItTo() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.producer("p", 1)), List.of(new Open("p"), new Close("p")))) {
            h.run(new Open("p"));
            var accepted = h.run(new ProduceAttempt("p", record("ok"), 5_000, 0));
            h.broker.on(ApiKeys.PRODUCE, received -> {
                var refused = h.acknowledgeProduce(received);
                refused.responses().forEach(t -> t.partitionResponses().forEach(p -> p.setErrorCode(org.apache.kafka.common.protocol.Errors.MESSAGE_TOO_LARGE.code()).setBaseOffset(-1)));
                return refused;
            });
            var refused = h.run(new ProduceAttempt("p", record("too-big"), 5_000, 0));
            h.run(new Close("p"));
            var attempts = h.report(ProducerOutcomeReport.class).receipts();
            var first = (ProducerOutcomeReport.Attempt) attempts.stream().filter(r -> r.action().equals(accepted)).findFirst().orElseThrow();
            assertTrue(first.succeeded() && first.error().isEmpty() && first.topic().equals(SourceHarness.TOPIC) && first.partition() == 0, String.valueOf(first));
            var second = (ProducerOutcomeReport.Attempt) attempts.stream().filter(r -> r.action().equals(refused)).findFirst().orElseThrow();
            assertTrue(!second.succeeded() && second.error().endsWith("RecordTooLargeException"), String.valueOf(second));
            assertEquals(org.apache.kafka.common.protocol.Errors.MESSAGE_TOO_LARGE.code(), second.kafkaCode().orElseThrow());
        }
    }

    @Test @SourceVerifies(Metadata.class)
    void metadataIsTheProducersFirstExchangeForThePlanTopic() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.producer("p", 1)), List.of(new Open("p"), new Close("p")))) {
            h.run(new Open("p"));
            assertTrue(h.broker.requests(ApiKeys.METADATA).isEmpty(), "opening a producer sends no Metadata");
            h.run(new Metadata("p"));
            h.run(new Close("p"));
            var asked = h.broker.requests(ApiKeys.METADATA).stream()
                    .flatMap(r -> ((org.apache.kafka.common.message.MetadataRequestData) r.body()).topics().stream())
                    .map(org.apache.kafka.common.message.MetadataRequestData.MetadataRequestTopic::name).toList();
            assertTrue(asked.contains(SourceHarness.TOPIC), String.valueOf(asked));
        }
    }
}
