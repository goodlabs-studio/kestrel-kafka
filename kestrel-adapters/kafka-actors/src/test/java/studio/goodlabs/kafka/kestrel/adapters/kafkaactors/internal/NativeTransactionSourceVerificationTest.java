// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.message.AddOffsetsToTxnRequestData;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.message.EndTxnResponseData;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Record;

/**
 * Source verification of the native transaction operation kinds that resolve, settle, recover and observe a transaction, seed an input
 * and process one record in a consume-transform-produce session: the real transactional Kafka producer (and, for the session, the real
 * group consumer) inside {@link KafkaActorSession} against a {@link FakeBroker} that plays the transaction coordinator, the partition
 * leader and the group coordinator. Each kind is judged on the requests that reached the peer and on the receipt the session reports;
 * a peer that fences, refuses or has nothing to deliver must leave the receipt showing that, never a pass.
 */
class NativeTransactionSourceVerificationTest {
    private static final String TXN = "txn-1";
    private static final String GROUP = "g";
    private static final List<Actor> ACTORS = List.of(Actor.transactionalProducer("t", TXN));
    private static final List<Action> OPEN_CLOSE = List.of(new Open("t"), new Close("t"));

    private static Record record(String value) { return new Record(new Fixed(0), value, null); }
    private static ResolveTransaction resolve(String last) { return new ResolveTransaction("t", Optional.of(record(last)), 5_000, 0, 5_000, false, 5_000); }

    private static TransactionResolutionReport.Resolution resolution(SourceHarness h, ActionRef action) {
        return h.report(TransactionResolutionReport.class).receipt("t", action);
    }

    /** An EndTxn answer that fences the first end it sees and accepts every later one. */
    private static void fenceFirstEnd(SourceHarness h) {
        var ends = new AtomicInteger();
        h.broker.on(ApiKeys.END_TXN, received -> new EndTxnResponseData().setErrorCode(ends.getAndIncrement() == 0 ? Errors.PRODUCER_FENCED.code() : Errors.NONE.code()));
    }

    // ---- ResolveTransaction / SettleTransaction ----------------------------------------------------------------------------------------

    @Test @SourceVerifies({ResolveTransaction.class, SettleTransaction.class})
    void resolvingSendsTheFinalRecordThenCommitsAndASettlementOfACommittedResolutionSendsNothingMore() throws Exception {
        try (var h = new SourceHarness(ACTORS, OPEN_CLOSE).transactional()) {
            h.run(new Open("t"));
            h.run(new BeginTransaction("t"));
            var resolved = h.run(resolve("last"));
            h.run(new SettleTransaction("t", new ActionRef(resolved)));
            h.run(new Close("t"));
            assertEquals(List.of("last"), h.producedValues());
            var ends = h.broker.requests(ApiKeys.END_TXN);
            assertEquals(1, ends.size(), "the commit was the only end, and the settlement added none");
            assertTrue(((EndTxnRequestData) ends.get(0).body()).committed());
            var receipt = resolution(h, new ActionRef(resolved));
            assertTrue(receipt.produced() && receipt.produceError().isEmpty() && receipt.commitAttempted() && receipt.committed() && receipt.commitError().isEmpty() && !receipt.abortAttempted(),
                    String.valueOf(receipt));
        }
    }

    @Test @SourceVerifies({ResolveTransaction.class, SettleTransaction.class})
    void aCoordinatorThatFencesTheCommitLeavesTheResolutionUncommittedWithTheClientsErrorAndTheSettlementAttemptsTheAbort() throws Exception {
        try (var h = new SourceHarness(ACTORS, OPEN_CLOSE).transactional()) {
            fenceFirstEnd(h);
            h.run(new Open("t"));
            h.run(new BeginTransaction("t"));
            var resolved = h.run(resolve("last"));
            h.run(new SettleTransaction("t", new ActionRef(resolved)));
            h.run(new Close("t"));
            var receipt = resolution(h, new ActionRef(resolved));
            assertTrue(receipt.commitAttempted() && !receipt.committed(), "a fenced commit is not a commit: " + receipt);
            assertTrue(receipt.commitError().endsWith("ProducerFencedException"), receipt.commitError());
            assertTrue(receipt.abortAttempted(), "the settlement attempted the abort the resolution left to it: " + receipt);
            assertTrue(((EndTxnRequestData) h.broker.requests(ApiKeys.END_TXN).get(0).body()).committed(), "the first end the coordinator saw was the commit");
        }
    }

    // ---- RecoverTransaction ------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies({RecoverTransaction.class, SettleTransaction.class})
    void aFreshProducerReusesTheTransactionIdToRedoWhatAnUncommittedResolutionLeftUndone() throws Exception {
        var actors = List.of(Actor.transactionalProducer("t", TXN), Actor.transactionalProducer("again", TXN));
        try (var h = new SourceHarness(actors, List.of(new Open("t"), new Close("t"), new Open("again"), new Close("again"))).transactional()) {
            fenceFirstEnd(h);
            h.run(new Open("t"));
            h.run(new BeginTransaction("t"));
            var resolved = h.run(resolve("first"));
            h.run(new SettleTransaction("t", new ActionRef(resolved)));
            h.run(new Close("t"));
            var recovered = h.run(new RecoverTransaction("again", "t", new ActionRef(resolved), Optional.of(record("second")), "", 5_000));
            var inits = h.broker.requests(ApiKeys.INIT_PRODUCER_ID).stream().map(r -> ((InitProducerIdRequestData) r.body()).transactionalId()).toList();
            assertEquals(List.of(TXN, TXN), inits, "the recovery initialized the same transactional id again");
            assertEquals(List.of("first", "second"), h.producedValues());
            var ends = h.broker.requests(ApiKeys.END_TXN);
            assertTrue(((EndTxnRequestData) ends.get(ends.size() - 1).body()).committed(), "the recovery committed");
            var recovery = h.report(TransactionResolutionReport.class).recoveries().stream().filter(r -> r.action().equals(recovered)).findFirst().orElseThrow();
            assertTrue(!recovery.skipped() && recovery.committed() && recovery.actor().equals("again") && recovery.prior().equals(resolved), String.valueOf(recovery));
        }
    }

    @Test @SourceVerifies(RecoverTransaction.class)
    void aResolutionThatCommittedIsNotRecoveredAndNoProducerInitializesTheTransactionAgain() throws Exception {
        var actors = List.of(Actor.transactionalProducer("t", TXN), Actor.transactionalProducer("again", TXN));
        try (var h = new SourceHarness(actors, List.of(new Open("t"), new Close("t"), new Open("again"), new Close("again"))).transactional()) {
            h.run(new Open("t"));
            h.run(new BeginTransaction("t"));
            var resolved = h.run(resolve("first"));
            h.run(new SettleTransaction("t", new ActionRef(resolved)));
            h.run(new Close("t"));
            var recovered = h.run(new RecoverTransaction("again", "t", new ActionRef(resolved), Optional.of(record("second")), "", 5_000));
            assertEquals(1, h.broker.requests(ApiKeys.INIT_PRODUCER_ID).size(), "a committed transaction is not initialized again");
            assertEquals(List.of("first"), h.producedValues());
            var recovery = h.report(TransactionResolutionReport.class).recoveries().stream().filter(r -> r.action().equals(recovered)).findFirst().orElseThrow();
            assertTrue(recovery.skipped() && !recovery.committed(), String.valueOf(recovery));
        }
    }

    // ---- ObserveProducerIdentity -------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(ObserveProducerIdentity.class)
    void theObservedIdentityIsTheOneTheClientHoldsAfterTheCoordinatorIssuedItNotOneTheTestExpects() throws Exception {
        try (var h = new SourceHarness(ACTORS, OPEN_CLOSE).transactional()) {
            h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> new InitProducerIdResponseData().setProducerId(4242L).setProducerEpoch((short) 3));
            h.run(new Open("t"));
            var began = h.run(new BeginTransaction("t"));
            h.run(new Produce("t", List.of(record("a")), 5_000));
            h.run(new EndTransaction("t", true, 5_000, 0));
            var observed = h.run(new ObserveProducerIdentity("t", 5_000));
            h.run(new Close("t"));
            var identity = h.report(NativeProducerIdentityReport.class).require("t", new ActionRef(observed));
            assertEquals(4242L, identity.producerId());
            assertEquals(3, identity.producerEpoch());
            var held = ((ClientOperationReport.Began) h.report(ClientOperationReport.class).receipts().stream().filter(r -> r.action().equals(began)).findFirst().orElseThrow()).identity().orElseThrow();
            assertEquals(4242L, held.producerId(), "the begin receipt and the observation agree on what the client holds");
            assertEquals(-1L, ((InitProducerIdRequestData) h.broker.requests(ApiKeys.INIT_PRODUCER_ID).get(0).body()).producerId(), "the client asked for a new identity");
        }
    }

    @Test @SourceVerifies(ObserveProducerIdentity.class)
    void aProducerThatHasNotInitializedHasNoIdentityToObserveAndNothingIsReported() throws Exception {
        try (var h = new SourceHarness(ACTORS, OPEN_CLOSE).transactional()) {
            h.run(new Open("t"));
            assertThrows(IllegalStateException.class, () -> h.run(new ObserveProducerIdentity("t", 5_000)));
            h.run(new Close("t"));
            assertTrue(h.broker.requests(ApiKeys.INIT_PRODUCER_ID).isEmpty());
            assertThrows(AssertionError.class, () -> h.report(NativeProducerIdentityReport.class), "no identity was reported");
        }
    }

    /** The seeding client is a default Kafka producer, which is idempotent: it asks for a producer identity (no transactional id) before it sends. */
    private static void idempotentSeed(SourceHarness h) {
        h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> new InitProducerIdResponseData().setProducerId(SourceHarness.PRODUCER_ID).setProducerEpoch((short) 0));
    }

    // ---- SeedRecord --------------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(SeedRecord.class)
    void aSeedIsSentByAnIndependentProducerToTheNamedPartitionAndReportedWithTheOffsetItWasAcknowledgedAt() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.producer("p", 1)), List.of(new Open("p"), new Close("p")))) {
            idempotentSeed(h);
            h.run(new Open("p"));
            var seeded = h.run(new SeedRecord(SourceHarness.TOPIC, 0, "seed-1", 5_000));
            h.run(new Close("p"));
            assertEquals(List.of("seed-1"), h.producedValues());
            var produce = (ProduceRequestData) h.broker.requests(ApiKeys.PRODUCE).get(0).body();
            assertTrue(produce.topicData().iterator().next().name().equals(SourceHarness.TOPIC) && produce.topicData().iterator().next().partitionData().get(0).index() == 0);
            var ack = ((ClientOperationReport.Seeded) h.report(ClientOperationReport.class).receipts().stream().filter(r -> r.action().equals(seeded)).findFirst().orElseThrow()).ack();
            assertTrue(ack.acknowledged() && ack.partition() == 0 && ack.offset() >= 41 && ack.topic().equals(SourceHarness.TOPIC) && ack.value().equals("seed-1"), String.valueOf(ack));
        }
    }

    @Test @SourceVerifies(SeedRecord.class)
    void aSeedTheLeaderRefusesIsReportedWithTheClientsErrorAndNoOffset() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.producer("p", 1)), List.of(new Open("p"), new Close("p")))) {
            idempotentSeed(h);
            h.broker.on(ApiKeys.PRODUCE, received -> {
                var refused = h.acknowledgeProduce(received);
                refused.responses().forEach(t -> t.partitionResponses().forEach(p -> p.setErrorCode(Errors.MESSAGE_TOO_LARGE.code()).setBaseOffset(-1)));
                return refused;
            });
            h.run(new Open("p"));
            var seeded = h.run(new SeedRecord(SourceHarness.TOPIC, 0, "seed-1", 5_000));
            h.run(new Close("p"));
            var ack = ((ClientOperationReport.Seeded) h.report(ClientOperationReport.class).receipts().stream().filter(r -> r.action().equals(seeded)).findFirst().orElseThrow()).ack();
            assertTrue(!ack.acknowledged() && ack.offset() == -1 && ack.error().contains("RecordTooLargeException"), "a refused seed is not an acknowledged one: " + ack);
        }
    }

    // ---- ProcessOne --------------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(ProcessOne.class)
    void processingConsumesTheInputRecordSendsTheOutputInTheTransactionAndTheCommitStagesTheNextOffset() throws Exception {
        var actors = List.of(Actor.groupTransaction("gt", GROUP, TXN, SourceHarness.TOPIC));
        try (var h = new SourceHarness(actors, List.of(new Open("gt"), new Close("gt"))).transactional()) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "in-1");
            h.run(new Open("gt"));
            h.run(new BeginTransaction("gt"));
            var processed = h.run(new ProcessOne("gt", "out-1", 10_000));
            h.run(new EndTransaction("gt", true, 5_000, 0));
            h.run(new Close("gt"));
            assertEquals(List.of("out-1"), h.producedValues(), "only the output was produced");
            var receipt = (ControlLaneReport.Processed) h.report(ControlLaneReport.class).receipts().stream()
                    .filter(r -> r instanceof ControlLaneReport.Processed p && p.action().equals(processed)).findFirst().orElseThrow();
            assertTrue(receipt.inputTopic().equals(SourceHarness.TOPIC) && receipt.inputPartition() == 0 && receipt.inputOffset() == 0 && "in-1".equals(receipt.input()), String.valueOf(receipt));
            assertTrue(receipt.outputTopic().equals(SourceHarness.TOPIC) && receipt.outputPartition() == 0 && receipt.outputOffset() >= 41 && receipt.output().equals("out-1"), String.valueOf(receipt));
            var add = (AddOffsetsToTxnRequestData) h.broker.requests(ApiKeys.ADD_OFFSETS_TO_TXN).get(0).body();
            assertTrue(add.groupId().equals(GROUP) && add.transactionalId().equals(TXN), String.valueOf(add));
            var commit = (TxnOffsetCommitRequestData) h.broker.requests(ApiKeys.TXN_OFFSET_COMMIT).get(0).body();
            assertEquals(GROUP, commit.groupId());
            assertEquals(1L, commit.topics().get(0).partitions().get(0).committedOffset(), "the staged position is the consumed offset plus one");
            assertTrue(((EndTxnRequestData) h.broker.requests(ApiKeys.END_TXN).get(0).body()).committed());
        }
    }

    @Test @SourceVerifies(ProcessOne.class)
    void anInputThatNeverArrivesFailsTheActionAndSendsNoOutputAndReportsNoProcessing() throws Exception {
        var actors = List.of(Actor.groupTransaction("gt", GROUP, TXN, SourceHarness.TOPIC));
        try (var h = new SourceHarness(actors, List.of(new Open("gt"), new Close("gt"))).transactional()) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("gt"));
            h.run(new BeginTransaction("gt"));
            assertThrows(java.util.concurrent.TimeoutException.class, () -> h.run(new ProcessOne("gt", "out-1", 600)));
            h.run(new Close("gt"));
            assertTrue(h.broker.requests(ApiKeys.PRODUCE).isEmpty(), "an output was produced for an input that never came");
            assertTrue(h.session.reports().stream().noneMatch(r -> r instanceof ControlLaneReport c && c.receipts().stream().anyMatch(x -> x instanceof ControlLaneReport.Processed)),
                    "no processing is reported for an input that never came");
        }
    }
}
