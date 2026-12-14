// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.ListOffsetsResponseData;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.MemoryRecords;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.BatchProduceReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WireAcksReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Source verification of the exact-wire request kinds that stand alone on one retained socket: the executor's own wire code
 * ({@code WireConnection}, {@code WireOperations}) runs against a {@link FakeBroker}. Each kind is judged on the request that reached
 * the peer (the exact version and every field the plan states) and on the receipt the session reports; a peer that refuses, withholds
 * or names nothing must leave a receipt that shows it, or no receipt, never a pass. What a real broker does is not established here.
 */
class WireExchangeSourceVerificationTest {
    private static List<Action> openClose(String... actors) {
        var actions = new ArrayList<Action>();
        for (var actor : actors) actions.add(new Open(actor));
        for (var actor : actors) actions.add(new Close(actor));
        return actions;
    }
    private static SourceHarness wire() throws Exception { return new SourceHarness(List.of(Actor.wire("w")), openClose("w")); }

    private static String hex(Uuid id) { return String.format("%016x%016x", id.getMostSignificantBits(), id.getLeastSignificantBits()); }
    private static int port(FakeBroker broker) { return Integer.parseInt(broker.address().substring(broker.address().indexOf(':') + 1)); }

    private static ActorWireReport.Response response(SourceHarness h, ActionId id) {
        return h.report(ActorWireReport.class).responses().stream().filter(r -> r.action().equals(id)).findFirst()
                .orElseThrow(() -> new AssertionError("no wire response for " + id));
    }
    private static <T extends ProtocolExchangeReport.Receipt> T exchange(SourceHarness h, ActionId id, Class<T> type) {
        return h.report(ProtocolExchangeReport.class).receipts().stream().filter(r -> r.action().equals(id)).map(type::cast).findFirst()
                .orElseThrow(() -> new AssertionError("no exchange receipt for " + id));
    }
    private static boolean reported(SourceHarness h, Class<?> report) {
        return h.session.reports().stream().anyMatch(report::isInstance);
    }

    /** Metadata that names each requested topic with this error and no partition. */
    private static void refuseTopics(SourceHarness h, Errors error) {
        int port = port(h.broker);
        h.broker.on(ApiKeys.METADATA, received -> {
            var data = new MetadataResponseData().setClusterId("fake-cluster").setControllerId(0);
            data.brokers().add(new MetadataResponseData.MetadataResponseBroker().setNodeId(0).setHost("127.0.0.1").setPort(port));
            for (var topic : ((MetadataRequestData) received.body()).topics())
                data.topics().add(new MetadataResponseData.MetadataResponseTopic().setName(topic.name()).setErrorCode(error.code()));
            return data;
        });
    }

    /** A Produce answer in which each topic's partitions answer the error {@code errorOf} gives for that topic. */
    private static ProduceResponseData produceAnswer(FakeBroker.Received received, java.util.function.Function<String, Errors> errorOf, boolean omitLastTopic) {
        var data = new ProduceResponseData();
        var topics = new ArrayList<>(((ProduceRequestData) received.body()).topicData());
        if (omitLastTopic) topics.remove(topics.size() - 1);
        for (var topic : topics) {
            var answer = new ProduceResponseData.TopicProduceResponse().setName(topic.name());
            var error = errorOf.apply(topic.name());
            for (var partition : topic.partitionData())
                answer.partitionResponses().add(new ProduceResponseData.PartitionProduceResponse().setIndex(partition.index())
                        .setErrorCode(error.code()).setBaseOffset(error == Errors.NONE ? 41 : -1));
            data.responses().add(answer);
        }
        return data;
    }

    private static List<String> values(ProduceRequestData.PartitionProduceData partition) {
        var values = new ArrayList<String>();
        for (var batch : ((MemoryRecords) partition.records()).batches())
            for (var record : batch) values.add(new String(record.value().array(), record.value().arrayOffset() + record.value().position(), record.value().remaining()));
        return values;
    }

    // ---- WireConnect -------------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(WireConnect.class)
    void connectingReplacesTheRetainedSocketWithOneToTheLeaderMetadataAdvertisesAndLaterExactRequestsGoThere() throws Exception {
        try (var h = wire(); var leader = new FakeBroker(SourceHarness.TOPIC, 1)) {
            leader.on(ApiKeys.PRODUCE, h::acknowledgeProduce);
            h.broker.advertiseBroker(1, leader.address()).leaderIs(1);
            h.run(new Open("w"));
            h.run(new WireConnect("w", 0, 5_000));
            leader.awaitConnections(1);
            var asked = h.broker.requests(ApiKeys.METADATA);
            assertEquals(1, asked.size());
            assertEquals(9, asked.get(0).version(), "the route is learned by an exact Metadata v9 on the retained socket");
            assertEquals(List.of(SourceHarness.TOPIC), ((MetadataRequestData) asked.get(0).body()).topics().stream().map(t -> t.name()).toList());
            var produced = h.run(new WireProduce("w", 0, 7, "after-connect", 5_000));
            h.run(new Close("w"));
            assertTrue(h.broker.requests(ApiKeys.PRODUCE).isEmpty(), "the bootstrap peer was not used once the leader was connected");
            assertEquals(1, leader.requests(ApiKeys.PRODUCE).size(), "the request reached the advertised leader");
            assertEquals(List.of(0), response(h, produced).errors());
        }
    }

    @Test @SourceVerifies(WireConnect.class)
    void aLeaderThatIsNotAdvertisedOrATopicThePeerDoesNotNameFailsTheActionAndLeavesTheRetainedSocketInUse() throws Exception {
        try (var h = wire()) {
            h.run(new Open("w"));
            h.broker.awaitConnections(1);
            h.broker.leaderIs(-1);
            assertThrows(IllegalStateException.class, () -> h.run(new WireConnect("w", 0, 5_000)));
            h.broker.leaderIs(0);
            assertThrows(IllegalStateException.class, () -> h.run(new WireConnect("w", 0, 5_000, "elsewhere")));
            var last = h.broker.requests(ApiKeys.METADATA).get(1);
            assertEquals(List.of("elsewhere"), ((MetadataRequestData) last.body()).topics().stream().map(t -> t.name()).toList(), "the route topic is the one named, not the plan's");
            assertEquals(1, h.broker.connections(), "a refused route opened no connection");
            var produced = h.run(new WireProduce("w", 0, 7, "still-here", 5_000));
            h.broker.advertiseTopic("elsewhere");
            h.run(new WireConnect("w", 0, 5_000, "elsewhere"));
            h.broker.awaitConnections(2);
            h.run(new Close("w"));
            assertEquals(List.of(0), response(h, produced).errors(), "the retained socket still served after the refused routes");
        }
    }

    // ---- WireMetadata ------------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(WireMetadata.class)
    void anExactMetadataRequestNamesTheTopicAtTheStatedVersionAndTheReceiptCarriesWhatTheAnswerSaid() throws Exception {
        try (var h = wire()) {
            h.run(new Open("w"));
            var v12 = h.run(new WireMetadata("w", SourceHarness.TOPIC, 12, 5_000));
            var v9 = h.run(new WireMetadata("w", SourceHarness.TOPIC, 9, 5_000, true));
            h.run(new Close("w"));
            var requests = h.broker.requests(ApiKeys.METADATA);
            assertEquals(2, requests.size());
            assertEquals(12, requests.get(0).version());
            assertEquals(9, requests.get(1).version());
            var first = (MetadataRequestData) requests.get(0).body();
            assertEquals(List.of(SourceHarness.TOPIC), first.topics().stream().map(t -> t.name()).toList());
            assertTrue(!first.allowAutoTopicCreation(), "auto-creation is off unless the plan allows it");
            assertTrue(((MetadataRequestData) requests.get(1).body()).allowAutoTopicCreation(), "the plan allowed auto-creation and the request says so");
            var partitions = List.of(new ProtocolExchangeReport.Partition(0, 0, 0, List.of(0), List.of()));
            assertEquals(new ProtocolExchangeReport.Metadata("w", v12, SourceHarness.TOPIC, 0, partitions, List.of(0), hex(h.broker.topicId()), OptionalInt.empty()),
                    exchange(h, v12, ProtocolExchangeReport.Metadata.class));
            assertEquals(new ProtocolExchangeReport.Metadata("w", v9, SourceHarness.TOPIC, 0, partitions, List.of(0), "", OptionalInt.empty()),
                    exchange(h, v9, ProtocolExchangeReport.Metadata.class), "a version without topic IDs reports none");
        }
    }

    @Test @SourceVerifies(WireMetadata.class)
    void aTopicTheBrokerRefusesIsReportedWithItsCodeAndNoPartitionsAndATopicItDoesNotNameLeavesNoReceipt() throws Exception {
        try (var h = wire()) {
            refuseTopics(h, Errors.UNKNOWN_TOPIC_OR_PARTITION);
            h.run(new Open("w"));
            var refused = h.run(new WireMetadata("w", SourceHarness.TOPIC, 12, 5_000));
            // a transport retry is not executed: the receipt it would need cannot be produced, and admission refuses it
            assertThrows(IllegalArgumentException.class, () -> h.run(new WireMetadata("w", SourceHarness.TOPIC, 12, 5_000, false, true)));
            // a peer that answers without naming the topic asked for is no answer about it
            h.broker.on(ApiKeys.METADATA, received -> new MetadataResponseData().setClusterId("fake-cluster").setControllerId(0));
            assertThrows(IllegalStateException.class, () -> h.run(new WireMetadata("w", "ghost", 12, 5_000)));
            h.run(new Close("w"));
            var receipt = exchange(h, refused, ProtocolExchangeReport.Metadata.class);
            assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), receipt.error());
            assertTrue(receipt.partitions().isEmpty() && receipt.topicId().isEmpty(), String.valueOf(receipt));
            assertEquals(1, h.report(ProtocolExchangeReport.class).receipts().size(), "only the answered request left a receipt");
        }
    }

    // ---- MetadataPipeline --------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(MetadataPipeline.class)
    void pipelinedMetadataRequestsAreWrittenWithoutReadingTheSocketStaysQuietWhileThePeerHoldsAndTheAnswersAreDrainedInArrivalOrder() throws Exception {
        try (var h = wire()) {
            int port = port(h.broker);
            var release = new CountDownLatch(1);
            var seen = new AtomicInteger();
            h.broker.on(ApiKeys.METADATA, received -> {
                if (seen.getAndIncrement() == 0) {
                    try { release.await(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
                }
                var data = new MetadataResponseData().setClusterId("fake-cluster").setControllerId(0);
                data.brokers().add(new MetadataResponseData.MetadataResponseBroker().setNodeId(0).setHost("127.0.0.1").setPort(port));
                for (var topic : ((MetadataRequestData) received.body()).topics())
                    data.topics().add(new MetadataResponseData.MetadataResponseTopic().setName(topic.name()).setTopicId(Uuid.randomUuid()));
                return data;
            });
            var topics = List.of("first", "second");
            h.run(new Open("w"));
            var send = h.run(new MetadataPipeline("w", PipelineMode.SEND, topics, 5_000));
            h.broker.awaitRequests(ApiKeys.METADATA, 1);
            // the peer holds its first answer, so nothing may arrive on the socket: the window is the observation
            var quiet = h.run(new MetadataPipeline("w", PipelineMode.QUIET, topics, 100));
            release.countDown();
            var drain = h.run(new MetadataPipeline("w", PipelineMode.DRAIN, topics, 5_000));
            h.run(new Close("w"));
            h.broker.awaitRequests(ApiKeys.METADATA, 2);
            var requests = h.broker.requests(ApiKeys.METADATA);
            assertTrue(requests.stream().allMatch(r -> r.version() == 12), "every pipelined request is the exact v12");
            assertEquals(List.of("first", "second"), requests.stream().map(r -> ((MetadataRequestData) r.body()).topics().get(0).name()).toList());
            var sent = exchange(h, send, ProtocolExchangeReport.Pipeline.class);
            assertEquals(2, sent.sent().size());
            assertTrue(sent.responses().isEmpty() && sent.quiet().isEmpty(), "sending reads nothing and decides nothing about silence");
            assertEquals(java.util.Optional.of(true), exchange(h, quiet, ProtocolExchangeReport.Pipeline.class).quiet());
            var drained = exchange(h, drain, ProtocolExchangeReport.Pipeline.class);
            assertEquals(sent.sent(), drained.responses().stream().map(ProtocolExchangeReport.Response::correlation).toList(), "answers are paired with the requests by correlation, in arrival order");
            assertEquals(List.of("first", "second"), drained.responses().stream().map(ProtocolExchangeReport.Response::topic).toList());
        }
    }

    @Test @SourceVerifies(MetadataPipeline.class)
    void aPeerThatEndsTheConnectionUnderTheOutstandingRequestsLeavesNoDrainReceipt() throws Exception {
        try (var h = wire()) {
            var topics = List.of("first", "second");
            h.broker.on(ApiKeys.METADATA, received -> { throw new FakeBroker.HangUp(); });
            h.run(new Open("w"));
            h.run(new MetadataPipeline("w", PipelineMode.SEND, topics, 5_000));
            h.broker.awaitRequests(ApiKeys.METADATA, 1);
            assertThrows(java.io.IOException.class, () -> h.run(new MetadataPipeline("w", PipelineMode.DRAIN, topics, 5_000)));
            h.run(new Close("w"));
            // the pipeline stays outstanding, so the session refuses to report a completion at all
            assertThrows(IllegalStateException.class, h.session::reports);
        }
    }

    // ---- WireProduce -------------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(WireProduce.class)
    void anExactProduceCarriesTheStatedVersionAndValueAndTheReceiptIsTheErrorTheBrokerAnswered() throws Exception {
        try (var h = wire()) {
            h.run(new Open("w"));
            var ok = h.run(new WireProduce("w", 0, 7, "exact-value", 4_000));
            h.broker.on(ApiKeys.PRODUCE, received -> produceAnswer(received, topic -> Errors.NOT_LEADER_OR_FOLLOWER, false));
            var refused = h.run(new WireProduce("w", 0, 7, "refused-value", 4_000));
            h.run(new Close("w"));
            var requests = h.broker.requests(ApiKeys.PRODUCE);
            assertEquals(2, requests.size());
            assertEquals(7, requests.get(0).version());
            var body = (ProduceRequestData) requests.get(0).body();
            assertEquals(-1, body.acks(), "the exact Produce waits for all replicas");
            assertEquals(4_000, body.timeoutMs());
            assertEquals(null, body.transactionalId(), "it is not a transactional request");
            var partition = body.topicData().iterator().next().partitionData().get(0);
            assertEquals(SourceHarness.TOPIC, body.topicData().iterator().next().name());
            assertEquals(0, partition.index());
            assertEquals(List.of("exact-value"), values(partition));
            assertEquals(ActorWireReport.Kind.PRODUCE, response(h, ok).kind());
            assertEquals(List.of(0), response(h, ok).errors());
            assertEquals(List.of((int) Errors.NOT_LEADER_OR_FOLLOWER.code()), response(h, refused).errors(), "a refusal is reported with its code, never as success");
        }
    }

    @Test @SourceVerifies(WireProduce.class)
    void aSilentPeerFailsTheActionAtItsBudgetAndLeavesNoReceipt() throws Exception {
        try (var h = wire()) {
            var release = new CountDownLatch(1);
            h.broker.on(ApiKeys.PRODUCE, received -> {
                try { release.await(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
                return h.acknowledgeProduce(received);
            });
            h.run(new Open("w"));
            // the budget is the observation of a peer that never answers: the only elapsed interval, and a short one
            assertThrows(java.net.SocketTimeoutException.class, () -> h.run(new WireProduce("w", 0, 7, "unanswered", 200)));
            release.countDown();
            h.run(new Close("w"));
            assertTrue(!reported(h, ActorWireReport.class), "no answer was read, so none is reported");
        }
    }

    // ---- WireListOffset ----------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(WireListOffset.class)
    void anExactListOffsetsAsksForTheStatedTimestampAndReportsTheOffsetAndErrorTheAnswerCarried() throws Exception {
        try (var h = wire()) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b", "c");
            h.run(new Open("w"));
            var latest = h.run(new WireListOffset("w", 0, 7, -1L, 5_000));
            var earliest = h.run(new WireListOffset("w", 0, 7, -2L, 5_000));
            h.broker.on(ApiKeys.LIST_OFFSETS, received -> {
                var data = new ListOffsetsResponseData();
                for (var t : ((ListOffsetsRequestData) received.body()).topics()) {
                    var answer = new ListOffsetsResponseData.ListOffsetsTopicResponse().setName(t.name());
                    for (var p : t.partitions())
                        answer.partitions().add(new ListOffsetsResponseData.ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex())
                                .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code()).setTimestamp(-1).setOffset(-1).setLeaderEpoch(-1));
                    data.topics().add(answer);
                }
                return data;
            });
            var refused = h.run(new WireListOffset("w", 0, 7, -1L, 5_000));
            h.run(new Close("w"));
            var requests = h.broker.requests(ApiKeys.LIST_OFFSETS);
            assertTrue(requests.stream().allMatch(r -> r.version() == 7));
            var firstPartition = ((ListOffsetsRequestData) requests.get(0).body()).topics().get(0);
            assertEquals(SourceHarness.TOPIC, firstPartition.name());
            assertEquals(0, firstPartition.partitions().get(0).partitionIndex());
            assertEquals(List.of(-1L, -2L, -1L), requests.stream().map(r -> ((ListOffsetsRequestData) r.body()).topics().get(0).partitions().get(0).timestamp()).toList());
            assertEquals(-1, ((ListOffsetsRequestData) requests.get(0).body()).topics().get(0).partitions().get(0).currentLeaderEpoch(), "no leader epoch is claimed");
            assertEquals(ActorWireReport.Kind.LIST_OFFSET, response(h, latest).kind());
            assertEquals(OptionalLong.of(3), response(h, latest).offset());
            assertEquals(OptionalLong.of(0), response(h, earliest).offset());
            assertEquals(List.of((int) Errors.NOT_LEADER_OR_FOLLOWER.code()), response(h, refused).errors());
            assertTrue(response(h, refused).offset().isEmpty(), "an answer that carries no offset reports none");
        }
    }

    // ---- WirePartitionRead -------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(WirePartitionRead.class)
    void anExactFetchAndAnExactListOffsetsCarryTheStatedVersionAndLeaderEpochAndAnEpochTheVersionCannotCarryIsRefusedBeforeAnythingIsSent() throws Exception {
        try (var h = wire()) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a");
            h.run(new Open("w"));
            var fetch = h.run(new WirePartitionRead("w", 0, PartitionReadOperation.FETCH, 12, 2, 5_000));
            var plain = h.run(new WirePartitionRead("w", 0, PartitionReadOperation.FETCH, 12, -1, 5_000));
            var listed = h.run(new WirePartitionRead("w", 0, PartitionReadOperation.LIST_OFFSETS, 7, 2, 5_000));
            assertThrows(IllegalStateException.class, () -> h.run(new WirePartitionRead("w", 0, PartitionReadOperation.FETCH, 8, 2, 5_000)), "Fetch v8 has no leader epoch");
            assertThrows(IllegalStateException.class, () -> h.run(new WirePartitionRead("w", 0, PartitionReadOperation.LIST_OFFSETS, 3, 2, 5_000)), "ListOffsets v3 has no leader epoch");
            assertEquals(2, h.broker.requests(ApiKeys.FETCH).size(), "the refused fetch sent nothing");
            assertEquals(1, h.broker.requests(ApiKeys.LIST_OFFSETS).size(), "the refused list sent nothing");
            peer.failFetchesWith(Errors.NOT_LEADER_OR_FOLLOWER);
            var refused = h.run(new WirePartitionRead("w", 0, PartitionReadOperation.FETCH, 12, -1, 5_000));
            h.run(new Close("w"));
            var fetches = h.broker.requests(ApiKeys.FETCH);
            assertEquals(12, fetches.get(0).version());
            var asked = ((FetchRequestData) fetches.get(0).body()).topics().get(0);
            assertEquals(SourceHarness.TOPIC, asked.topic(), "a name-addressed Fetch");
            assertEquals(0, asked.partitions().get(0).partition());
            assertEquals(0L, asked.partitions().get(0).fetchOffset());
            assertEquals(2, asked.partitions().get(0).currentLeaderEpoch());
            assertEquals(-1, ((FetchRequestData) fetches.get(1).body()).topics().get(0).partitions().get(0).currentLeaderEpoch(), "no epoch is claimed when the plan states none");
            var listing = h.broker.requests(ApiKeys.LIST_OFFSETS).get(0);
            assertEquals(7, listing.version());
            assertEquals(2, ((ListOffsetsRequestData) listing.body()).topics().get(0).partitions().get(0).currentLeaderEpoch());
            for (var id : List.of(fetch, plain, listed)) {
                assertEquals(ActorWireReport.Kind.PARTITION_READ, response(h, id).kind());
                assertEquals(List.of(0), response(h, id).errors());
            }
            assertEquals(List.of((int) Errors.NOT_LEADER_OR_FOLLOWER.code()), response(h, refused).errors(), "a refused fetch is reported with its code");
        }
    }

    // ---- WireInitProducerId ------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(WireInitProducerId.class)
    void aNonTransactionalInitializationAtTheStatedVersionReportsTheIdentityTheBrokerIssuedAndAnErrorIssuesNone() throws Exception {
        try (var h = wire()) {
            h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> new InitProducerIdResponseData().setProducerId(77).setProducerEpoch((short) 3));
            h.run(new Open("w"));
            var v1 = h.run(new WireInitProducerId("w", 1, 5_000));
            var v4 = h.run(new WireInitProducerId("w", 4, 5_000));
            h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> new InitProducerIdResponseData().setErrorCode(Errors.CLUSTER_AUTHORIZATION_FAILED.code()).setProducerId(-1).setProducerEpoch((short) -1));
            assertThrows(IllegalStateException.class, () -> h.run(new WireInitProducerId("w", 1, 5_000)));
            h.run(new Close("w"));
            var requests = h.broker.requests(ApiKeys.INIT_PRODUCER_ID);
            assertEquals(List.of((short) 1, (short) 4, (short) 1), requests.stream().map(FakeBroker.Received::version).toList());
            var body = (InitProducerIdRequestData) requests.get(0).body();
            assertEquals(null, body.transactionalId(), "a non-transactional initialization names no transactional ID");
            assertEquals(-1L, body.producerId());
            assertEquals((short) -1, body.producerEpoch());
            assertEquals(new ProtocolExchangeReport.InitIdentity("w", v1, 77, 3, 1), exchange(h, v1, ProtocolExchangeReport.InitIdentity.class));
            assertEquals(new ProtocolExchangeReport.InitIdentity("w", v4, 77, 3, 4), exchange(h, v4, ProtocolExchangeReport.InitIdentity.class));
            assertEquals(2, h.report(ProtocolExchangeReport.class).receipts().size(), "the refused initialization issued no identity and left no receipt");
        }
    }

    // ---- WireBatchProduce --------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(WireBatchProduce.class)
    void oneProduceNamesEveryEntityAndTheReceiptCarriesEachEntitysOwnErrorWhileAnAnswerMissingAnEntityLeavesNoReceipt() throws Exception {
        var orders = new TopicPartition(SourceHarness.TOPIC, 0);
        var billing = new TopicPartition("billing", 0);
        var batch = new WireBatchProduce("w", 7, -1, List.of(new ProduceEntity(orders, "for-orders"), new ProduceEntity(billing, "for-billing")), 5_000);
        try (var h = wire()) {
            h.broker.on(ApiKeys.PRODUCE, received -> produceAnswer(received, topic -> topic.equals("billing") ? Errors.UNKNOWN_TOPIC_OR_PARTITION : Errors.NONE, false));
            h.run(new Open("w"));
            var id = h.run(batch);
            h.broker.on(ApiKeys.PRODUCE, received -> produceAnswer(received, topic -> Errors.NONE, true));
            assertThrows(IllegalArgumentException.class, () -> h.run(batch));
            h.run(new Close("w"));
            var requests = h.broker.requests(ApiKeys.PRODUCE);
            assertEquals(2, requests.size(), "each batch was one request, never split per entity");
            assertEquals(7, requests.get(0).version());
            var body = (ProduceRequestData) requests.get(0).body();
            assertEquals(-1, body.acks());
            assertEquals(5_000, body.timeoutMs());
            var topics = new ArrayList<>(body.topicData());
            assertEquals(List.of(SourceHarness.TOPIC, "billing"), topics.stream().map(t -> t.name()).toList());
            assertEquals(List.of("for-orders"), values(topics.get(0).partitionData().get(0)));
            assertEquals(List.of("for-billing"), values(topics.get(1).partitionData().get(0)));
            var receipt = h.report(BatchProduceReport.class).receipt("w", new ActionRef(id));
            assertEquals(java.util.Map.of(orders, 0, billing, (int) Errors.UNKNOWN_TOPIC_OR_PARTITION.code()), receipt.errors());
            assertEquals(1, h.report(BatchProduceReport.class).receipts().size(), "the incomplete answer left no receipt");
        }
    }

    // ---- WireAcksProduce ---------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(WireAcksProduce.class)
    void anAcknowledgedProduceReadsTheAnswerAndAnAcksZeroProduceReadsNoneAndNeitherIsReportedAsDurable() throws Exception {
        try (var h = wire()) {
            h.run(new Open("w"));
            var all = h.run(new WireAcksProduce("w", 0, 7, -1, "all-acks", false, 5_000));
            h.broker.on(ApiKeys.PRODUCE, received -> produceAnswer(received, topic -> Errors.REQUEST_TIMED_OUT, false));
            var timedOut = h.run(new WireAcksProduce("w", 0, 7, 1, "leader-acks", false, 5_000));
            // acks=0 has no answer: the client writes and reads nothing, so it is the last request on this socket
            var none = h.run(new WireAcksProduce("w", 0, 7, 0, "no-acks", false, 5_000));
            h.broker.awaitRequests(ApiKeys.PRODUCE, 3);
            h.run(new Close("w"));
            var requests = h.broker.requests(ApiKeys.PRODUCE);
            assertEquals(List.of((short) -1, (short) 1, (short) 0), requests.stream().map(r -> ((ProduceRequestData) r.body()).acks()).toList());
            assertTrue(requests.stream().allMatch(r -> r.version() == 7));
            assertEquals(List.of("all-acks", "leader-acks", "no-acks"), h.producedValues());
            var receipts = h.report(WireAcksReport.class);
            assertEquals(new WireAcksReport.Receipt("w", all, true, OptionalInt.of(0), ""), receipts.receipt("w", new ActionRef(all)));
            assertEquals(new WireAcksReport.Receipt("w", timedOut, true, OptionalInt.of(Errors.REQUEST_TIMED_OUT.code()), ""), receipts.receipt("w", new ActionRef(timedOut)),
                    "a broker's refusal is the receipt, not a success");
            assertEquals(new WireAcksReport.Receipt("w", none, true, OptionalInt.empty(), ""), receipts.receipt("w", new ActionRef(none)), "no answer is read for acks=0");
        }
    }

    @Test @SourceVerifies(WireAcksProduce.class)
    void aFreshConnectionIsOpenedToTheRetainedPeerAndAnUnreachablePeerIsReportedAsATransportOutcomeNotAKafkaResult() throws Exception {
        try (var h = wire()) {
            h.run(new Open("w"));
            h.broker.awaitConnections(1);
            var fresh = h.run(new WireAcksProduce("w", 0, 7, 1, "fresh", true, 5_000));
            h.broker.awaitConnections(2);
            assertEquals(2, h.broker.connections(), "the produce used a connection of its own");
            h.broker.close();
            var unreachable = h.run(new WireAcksProduce("w", 0, 7, 1, "unreachable", true, 5_000));
            h.run(new Close("w"));
            var receipts = h.report(WireAcksReport.class);
            assertEquals(new WireAcksReport.Receipt("w", fresh, true, OptionalInt.of(0), ""), receipts.receipt("w", new ActionRef(fresh)));
            var refused = receipts.receipt("w", new ActionRef(unreachable));
            assertTrue(!refused.sent() && refused.error().isEmpty() && refused.transport().startsWith("ConnectException"), String.valueOf(refused));
            assertEquals(List.of("fresh"), h.producedValues(), "nothing reached the peer once it was gone");
        }
    }
}
