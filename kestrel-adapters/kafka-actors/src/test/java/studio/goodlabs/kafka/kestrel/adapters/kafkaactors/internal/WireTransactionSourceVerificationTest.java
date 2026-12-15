// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.message.AddOffsetsToTxnRequestData;
import org.apache.kafka.common.message.AddPartitionsToTxnRequestData;
import org.apache.kafka.common.message.AddPartitionsToTxnResponseData;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.message.EndTxnResponseData;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.MemoryRecords;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Source verification of the classic transaction operation kinds, through {@link KafkaActorSession} and its exact-wire transaction
 * code against a {@link FakeBroker} that plays the transaction coordinator, the partition leader and the group coordinator. Each
 * kind is judged on the request that reached the peer and on the receipt the session reports; a peer that refuses, fences or
 * withholds must leave the receipt showing that, never a pass. What a real coordinator does is not established here.
 */
class WireTransactionSourceVerificationTest {
    private static final String TXN = "txn-1";
    private static final long PRODUCER_ID = SourceHarness.PRODUCER_ID;

    private static List<Actor> one() { return List.of(Actor.classicTransactionWire("t", TXN)); }
    private static List<Action> opened(String... actors) {
        var actions = new java.util.ArrayList<Action>();
        for (var actor : actors) actions.add(new Open(actor));
        for (var actor : actors) actions.add(new Close(actor));
        return actions;
    }
    private static TransactionExchange exchange(TransactionOperation operation) { return new TransactionExchange("t", operation, "", Optional.empty(), 0, 5_000); }
    private static TransactionExchange produce(String value) { return new TransactionExchange("t", TransactionOperation.PRODUCE, value, Optional.empty(), 0, 5_000); }
    private static TransactionExchange end(boolean commit, int epochDelta) { return new TransactionExchange("t", TransactionOperation.END, "", Optional.of(commit), epochDelta, 5_000); }

    private static ActorWireReport.Response response(SourceHarness h, ActionId id) {
        return h.report(ActorWireReport.class).responses().stream().filter(r -> r.action().equals(id)).findFirst()
                .orElseThrow(() -> new AssertionError("no wire response for " + id));
    }

    private static long batchProducerId(ProduceRequestData request) {
        return ((MemoryRecords) request.topicData().iterator().next().partitionData().get(0).records()).batches().iterator().next().producerId();
    }
    private static short batchEpoch(ProduceRequestData request) {
        return ((MemoryRecords) request.topicData().iterator().next().partitionData().get(0).records()).batches().iterator().next().producerEpoch();
    }

    @Test @SourceVerifies(TransactionExchange.class)
    void theExchangeSendsEachClassicTransactionRequestWithTheIdentityTheCoordinatorIssuedAndReportsEachAnswer() throws Exception {
        try (var h = new SourceHarness(one(), opened("t")).transactional()) {
            h.run(new Open("t"));
            var discover = h.run(exchange(TransactionOperation.DISCOVER));
            var init = h.run(exchange(TransactionOperation.INIT));
            var enrol = h.run(exchange(TransactionOperation.ENROL));
            var produced = h.run(produce("late"));
            var ended = h.run(end(true, 0));
            h.run(new Close("t"));

            var lookup = h.broker.requests(ApiKeys.FIND_COORDINATOR).get(0);
            assertEquals(3, lookup.version());
            assertEquals(TXN, ((FindCoordinatorRequestData) lookup.body()).key());
            assertEquals(1, ((FindCoordinatorRequestData) lookup.body()).keyType(), "a transaction coordinator is asked for, not a group coordinator");
            var initRequest = (InitProducerIdRequestData) h.broker.requests(ApiKeys.INIT_PRODUCER_ID).get(0).body();
            assertEquals(TXN, initRequest.transactionalId());
            assertEquals(-1L, initRequest.producerId(), "an initialization carries no earlier identity");
            var enrolRequest = h.broker.requests(ApiKeys.ADD_PARTITIONS_TO_TXN).get(0);
            assertEquals(3, enrolRequest.version());
            var enrolBody = (AddPartitionsToTxnRequestData) enrolRequest.body();
            assertEquals(PRODUCER_ID, enrolBody.v3AndBelowProducerId());
            assertEquals(0, enrolBody.v3AndBelowProducerEpoch());
            assertEquals(SourceHarness.TOPIC, enrolBody.v3AndBelowTopics().iterator().next().name());
            var produceRequest = (ProduceRequestData) h.broker.requests(ApiKeys.PRODUCE).get(0).body();
            assertEquals(TXN, produceRequest.transactionalId());
            assertEquals(PRODUCER_ID, batchProducerId(produceRequest));
            assertEquals(List.of("late"), h.producedValues());
            var endRequest = (EndTxnRequestData) h.broker.requests(ApiKeys.END_TXN).get(0).body();
            assertTrue(endRequest.committed() && endRequest.producerId() == PRODUCER_ID && endRequest.producerEpoch() == 0 && endRequest.transactionalId().equals(TXN));

            assertEquals(List.of(0), response(h, discover).errors());
            var issued = response(h, init);
            assertEquals(List.of(0), issued.errors());
            assertEquals(new ActorWireReport.Response.Identity(PRODUCER_ID, 0), issued.identity().orElseThrow());
            assertEquals(List.of(0), response(h, enrol).errors());
            assertEquals(List.of(0), response(h, produced).errors());
            assertEquals(List.of(0), response(h, ended).errors());
            assertEquals(ActorWireReport.Kind.TRANSACTION, response(h, ended).kind());
        }
    }

    @Test @SourceVerifies(TransactionExchange.class)
    void aCoordinatorThatRefusesTheInitializationOrFencesAStaleEpochIsReportedWithItsCodeAndIssuesNoIdentity() throws Exception {
        try (var h = new SourceHarness(one(), opened("t")).transactional()) {
            h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> new InitProducerIdResponseData().setErrorCode(Errors.COORDINATOR_LOAD_IN_PROGRESS.code()).setProducerId(-1).setProducerEpoch((short) -1));
            h.run(new Open("t"));
            var refused = h.run(exchange(TransactionOperation.INIT));
            h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> new InitProducerIdResponseData().setProducerId(PRODUCER_ID).setProducerEpoch((short) 0));
            h.broker.on(ApiKeys.END_TXN, received -> new EndTxnResponseData().setErrorCode(((EndTxnRequestData) received.body()).producerEpoch() == 0 ? Errors.NONE.code() : Errors.INVALID_PRODUCER_EPOCH.code()));
            h.run(exchange(TransactionOperation.INIT));
            var stale = h.run(end(false, 1));
            h.run(new Close("t"));
            var refusal = response(h, refused);
            assertEquals(List.of(Errors.COORDINATOR_LOAD_IN_PROGRESS.code() + 0), refusal.errors());
            assertTrue(refusal.identity().isEmpty(), "a refused initialization issues no identity");
            assertEquals(1, ((EndTxnRequestData) h.broker.requests(ApiKeys.END_TXN).get(0).body()).producerEpoch(), "the deliberately stale epoch was sent");
            assertEquals(List.of((int) Errors.INVALID_PRODUCER_EPOCH.code()), response(h, stale).errors());
        }
    }

    /** A coordinator that issues each initialization the next epoch and fences every request that carries an older one. */
    private static AtomicInteger fencingCoordinator(SourceHarness h, CountDownLatch holdFirstInit) {
        var epoch = new AtomicInteger(-1);
        var first = new AtomicBoolean(true);
        h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> {
            int issued = epoch.incrementAndGet();
            if (first.getAndSet(false) && holdFirstInit != null) {
                try { holdFirstInit.await(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            }
            return new InitProducerIdResponseData().setProducerId(PRODUCER_ID).setProducerEpoch((short) issued);
        });
        h.broker.on(ApiKeys.ADD_PARTITIONS_TO_TXN, received -> {
            var request = (AddPartitionsToTxnRequestData) received.body();
            var data = new AddPartitionsToTxnResponseData();
            for (var topic : request.v3AndBelowTopics()) {
                var result = new AddPartitionsToTxnResponseData.AddPartitionsToTxnTopicResult().setName(topic.name());
                for (int partition : topic.partitions())
                    result.resultsByPartition().add(new AddPartitionsToTxnResponseData.AddPartitionsToTxnPartitionResult().setPartitionIndex(partition)
                            .setPartitionErrorCode(request.v3AndBelowProducerEpoch() < epoch.get() ? Errors.INVALID_PRODUCER_EPOCH.code() : Errors.NONE.code()));
                data.resultsByTopicV3AndBelow().add(result);
            }
            return data;
        });
        h.broker.on(ApiKeys.PRODUCE, received -> {
            var answer = h.acknowledgeProduce(received);
            if (batchEpoch((ProduceRequestData) received.body()) < epoch.get())
                answer.responses().forEach(t -> t.partitionResponses().forEach(p -> p.setErrorCode(Errors.INVALID_PRODUCER_EPOCH.code()).setBaseOffset(-1)));
            return answer;
        });
        h.broker.on(ApiKeys.END_TXN, received -> new EndTxnResponseData().setErrorCode(
                ((EndTxnRequestData) received.body()).producerEpoch() < epoch.get() ? Errors.INVALID_PRODUCER_EPOCH.code() : Errors.NONE.code()));
        return epoch;
    }

    @Test @SourceVerifies({StartTransactionInit.class, AwaitTransactionInit.class, ProbeSupersededTransaction.class})
    void anInitializationHeldByTheCoordinatorStaysOutstandingWhileALaterOneIsIssuedAndTheSupersededIdentityIsProbedAndFenced() throws Exception {
        var actors = List.of(Actor.classicTransactionWire("old", TXN), Actor.classicTransactionWire("new", TXN));
        try (var h = new SourceHarness(actors, opened("old", "new")).transactional()) {
            var release = new CountDownLatch(1);
            fencingCoordinator(h, release);
            h.run(new Open("old"));
            h.run(new Open("new"));
            var startOld = h.run(new StartTransactionInit("old", 5_000));
            h.broker.awaitRequests(ApiKeys.INIT_PRODUCER_ID, 1);
            var startNew = h.run(new StartTransactionInit("new", 5_000));
            h.broker.awaitRequests(ApiKeys.INIT_PRODUCER_ID, 2);
            // The older initialization is still unanswered: the control lane returned, and the later one completes ahead of it.
            var awaitNew = h.run(new AwaitTransactionInit("new", new ActionRef(startNew)));
            release.countDown();
            var awaitOld = h.run(new AwaitTransactionInit("old", new ActionRef(startOld)));
            var probe = h.run(new ProbeSupersededTransaction("old", "new", "late", 5_000));
            h.run(new Close("old"));
            h.run(new Close("new"));

            var report = h.report(OverlappingInitReport.class);
            var older = report.init("old", new ActionRef(awaitOld));
            var newer = report.init("new", new ActionRef(awaitNew));
            assertEquals(0, older.error());
            assertEquals(OptionalInt.of(0), older.epoch());
            assertEquals(OptionalInt.of(1), newer.epoch());
            assertEquals(java.util.OptionalLong.of(PRODUCER_ID), older.producerId());
            assertTrue(!older.sameIdentity(newer), "the two initializations were issued different epochs");
            // The probe used only what the older initialization returned: its producer id and epoch zero, and the coordinator fenced all three.
            assertEquals(List.of((int) Errors.INVALID_PRODUCER_EPOCH.code(), (int) Errors.INVALID_PRODUCER_EPOCH.code(), (int) Errors.INVALID_PRODUCER_EPOCH.code()),
                    report.probe("old", new ActionRef(probe)).codes());
            var enrolBody = (AddPartitionsToTxnRequestData) h.broker.requests(ApiKeys.ADD_PARTITIONS_TO_TXN).get(0).body();
            assertEquals(PRODUCER_ID, enrolBody.v3AndBelowProducerId());
            assertEquals(0, enrolBody.v3AndBelowProducerEpoch());
            var produceRequest = (ProduceRequestData) h.broker.requests(ApiKeys.PRODUCE).get(0).body();
            assertEquals(0, batchEpoch(produceRequest));
            assertEquals(List.of("late"), h.producedValues());
            var endBody = (EndTxnRequestData) h.broker.requests(ApiKeys.END_TXN).get(0).body();
            assertTrue(endBody.committed() && endBody.producerEpoch() == 0);
        }
    }

    @Test @SourceVerifies({AwaitTransactionInit.class, ProbeSupersededTransaction.class})
    void aRejectedInitializationAdoptsNoIdentityAndTheProbeSendsNothing() throws Exception {
        var actors = List.of(Actor.classicTransactionWire("old", TXN), Actor.classicTransactionWire("new", TXN));
        try (var h = new SourceHarness(actors, opened("old", "new")).transactional()) {
            var rejectNext = new AtomicBoolean(true);
            h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> rejectNext.getAndSet(false)
                    ? new InitProducerIdResponseData().setErrorCode(Errors.CONCURRENT_TRANSACTIONS.code()).setProducerId(-1).setProducerEpoch((short) -1)
                    : new InitProducerIdResponseData().setProducerId(PRODUCER_ID).setProducerEpoch((short) 1));
            h.run(new Open("old"));
            h.run(new Open("new"));
            var startOld = h.run(new StartTransactionInit("old", 5_000));
            var awaitOld = h.run(new AwaitTransactionInit("old", new ActionRef(startOld)));
            var startNew = h.run(new StartTransactionInit("new", 5_000));
            h.run(new AwaitTransactionInit("new", new ActionRef(startNew)));
            var probe = h.run(new ProbeSupersededTransaction("old", "new", "late", 5_000));
            h.run(new Close("old"));
            h.run(new Close("new"));
            var report = h.report(OverlappingInitReport.class);
            var rejected = report.init("old", new ActionRef(awaitOld));
            assertEquals((int) Errors.CONCURRENT_TRANSACTIONS.code(), rejected.error());
            assertTrue(rejected.producerId().isEmpty() && rejected.epoch().isEmpty(), "a rejected initialization adopts no identity: " + rejected);
            assertEquals(List.of(), report.probe("old", new ActionRef(probe)).codes());
            for (var api : List.of(ApiKeys.ADD_PARTITIONS_TO_TXN, ApiKeys.PRODUCE, ApiKeys.END_TXN))
                assertTrue(h.broker.requests(api).isEmpty(), "the probe sent " + api + " with no identity");
        }
    }

    @Test @SourceVerifies(StageTransactionalOffset.class)
    void stagingEnrolsTheGroupThenCommitsTheOffsetWithTheIdentityTheCoordinatorIssued() throws Exception {
        var actors = List.of(Actor.classicTransactionWire("t", TXN), Actor.classicGroupWire("gw", "g"));
        try (var h = new SourceHarness(actors, opened("t", "gw")).transactional()) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("t"));
            h.run(new Open("gw"));
            h.run(exchange(TransactionOperation.INIT));
            h.run(new GroupExchange("gw", GroupOperation.JOIN, java.util.OptionalLong.empty(), false, 5_000, ""));
            var staged = h.run(new StageTransactionalOffset("t", "gw", 9, 5_000));
            h.run(new Close("t"));
            h.run(new Close("gw"));
            var add = (AddOffsetsToTxnRequestData) h.broker.requests(ApiKeys.ADD_OFFSETS_TO_TXN).get(0).body();
            assertTrue(add.transactionalId().equals(TXN) && add.groupId().equals("g") && add.producerId() == PRODUCER_ID && add.producerEpoch() == 0, String.valueOf(add));
            var commit = (TxnOffsetCommitRequestData) h.broker.requests(ApiKeys.TXN_OFFSET_COMMIT).get(0).body();
            assertTrue(commit.transactionalId().equals(TXN) && commit.groupId().equals("g") && commit.producerId() == PRODUCER_ID, String.valueOf(commit));
            var partition = commit.topics().get(0).partitions().get(0);
            assertEquals(SourceHarness.TOPIC, commit.topics().get(0).name());
            assertEquals(9L, partition.committedOffset());
            var receipt = (ProducerOutcomeReport.StagedOffset) h.report(ProducerOutcomeReport.class).receipts().stream().filter(r -> r.action().equals(staged)).findFirst().orElseThrow();
            assertTrue(receipt.addOffsetsError() == 0 && receipt.txnOffsetCommitError() == 0 && receipt.producerId() == PRODUCER_ID && receipt.producerEpoch() == 0 && receipt.groupActor().equals("gw"), String.valueOf(receipt));
        }
    }

    @Test @SourceVerifies(StageTransactionalOffset.class)
    void aRefusedEnrolmentIsReportedWithItsCodeAndNoOffsetCommitIsSent() throws Exception {
        var actors = List.of(Actor.classicTransactionWire("t", TXN), Actor.classicGroupWire("gw", "g"));
        try (var h = new SourceHarness(actors, opened("t", "gw")).transactional()) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.broker.on(ApiKeys.ADD_OFFSETS_TO_TXN, received -> new org.apache.kafka.common.message.AddOffsetsToTxnResponseData().setErrorCode(Errors.INVALID_PRODUCER_EPOCH.code()));
            h.run(new Open("t"));
            h.run(new Open("gw"));
            h.run(exchange(TransactionOperation.INIT));
            h.run(new GroupExchange("gw", GroupOperation.JOIN, java.util.OptionalLong.empty(), false, 5_000, ""));
            var refused = h.run(new StageTransactionalOffset("t", "gw", 9, 5_000));
            h.broker.on(ApiKeys.ADD_OFFSETS_TO_TXN, received -> new org.apache.kafka.common.message.AddOffsetsToTxnResponseData());
            h.broker.on(ApiKeys.TXN_OFFSET_COMMIT, received -> {
                var data = new TxnOffsetCommitResponseData();
                for (var topic : ((TxnOffsetCommitRequestData) received.body()).topics()) {
                    var answer = new TxnOffsetCommitResponseData.TxnOffsetCommitResponseTopic().setName(topic.name());
                    for (var partition : topic.partitions())
                        answer.partitions().add(new TxnOffsetCommitResponseData.TxnOffsetCommitResponsePartition().setPartitionIndex(partition.partitionIndex()).setErrorCode(Errors.GROUP_AUTHORIZATION_FAILED.code()));
                    data.topics().add(answer);
                }
                return data;
            });
            var refusedCommit = h.run(new StageTransactionalOffset("t", "gw", 9, 5_000));
            h.run(new Close("t"));
            h.run(new Close("gw"));
            var receipts = h.report(ProducerOutcomeReport.class).receipts();
            var first = (ProducerOutcomeReport.StagedOffset) receipts.stream().filter(r -> r.action().equals(refused)).findFirst().orElseThrow();
            assertEquals(Errors.INVALID_PRODUCER_EPOCH.code(), first.addOffsetsError());
            assertEquals(1, h.broker.requests(ApiKeys.TXN_OFFSET_COMMIT).size(), "only the second staging reached the group coordinator: the first was refused at the enrolment");
            var second = (ProducerOutcomeReport.StagedOffset) receipts.stream().filter(r -> r.action().equals(refusedCommit)).findFirst().orElseThrow();
            assertTrue(second.addOffsetsError() == 0 && second.txnOffsetCommitError() == Errors.GROUP_AUTHORIZATION_FAILED.code(), String.valueOf(second));
        }
    }
}
