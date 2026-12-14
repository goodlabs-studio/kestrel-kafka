// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.FindCoordinatorResponseData;
import org.apache.kafka.common.message.HeartbeatRequestData;
import org.apache.kafka.common.message.HeartbeatResponseData;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.LeaveGroupRequestData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.OutstandingRequestReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorRoute;
import studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult;
import studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Source verification of the coordinator-lookup and classic group-exchange operation kinds: the executor's exact-wire code runs
 * against a {@link FakeBroker} that answers FindCoordinator and behaves as a one-member group coordinator ({@link ConsumerPeer}) and
 * as a transaction coordinator. Each kind is judged on the request that reached the peer and on the receipt the session reports; a
 * peer that refuses, withholds or advertises nothing must leave the receipt showing that, never a pass. What a real coordinator does
 * is not established here.
 */
class CoordinatorSourceVerificationTest {
    private static final String GROUP = "g";
    private static final String TXN = "txn-1";

    private static List<Action> openClose(String... actors) {
        var actions = new java.util.ArrayList<Action>();
        for (var actor : actors) actions.add(new Open(actor));
        for (var actor : actors) actions.add(new Close(actor));
        return actions;
    }
    private static GroupExchange group(String actor, GroupOperation operation) { return new GroupExchange(actor, operation, OptionalLong.empty(), false, 5_000, operation == GroupOperation.DISCOVER ? "witness" : ""); }
    private static GroupExchange commit(String actor, long offset, boolean memberless) { return new GroupExchange(actor, GroupOperation.COMMIT, OptionalLong.of(offset), memberless, 5_000, ""); }
    private static LookupCoordinator lookup(CoordinatorKind kind, int version, boolean retry, String... keys) { return new LookupCoordinator("w", kind, version, List.of(keys), retry, 5_000); }

    private static ActorWireReport.Response response(SourceHarness h, ActionId id) {
        return h.report(ActorWireReport.class).responses().stream().filter(r -> r.action().equals(id)).findFirst()
                .orElseThrow(() -> new AssertionError("no wire response for " + id));
    }

    /** A coordinator that answers every FindCoordinator request with this error code and no coordinator. */
    private static void refuseLookups(SourceHarness h, Errors error) {
        h.broker.on(ApiKeys.FIND_COORDINATOR, received -> {
            var data = new FindCoordinatorResponseData();
            if (received.version() >= 4) {
                for (var key : ((FindCoordinatorRequestData) received.body()).coordinatorKeys())
                    data.coordinators().add(new FindCoordinatorResponseData.Coordinator().setKey(key).setErrorCode(error.code()).setNodeId(-1).setHost("").setPort(-1));
            } else {
                data.setErrorCode(error.code()).setNodeId(-1).setHost("").setPort(-1);
            }
            return data;
        });
    }

    // ---- LookupCoordinator -------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(LookupCoordinator.class)
    void aLookupNamesEveryKeyInOneRequestAndReportsTheCoordinatorEachWasGivenInTheOrderAsked() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w"))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("w"));
            var v4 = h.run(lookup(CoordinatorKind.GROUP, 4, false, "g1", "g2"));
            var v3 = h.run(lookup(CoordinatorKind.TRANSACTION, 3, false, TXN));
            h.run(new Close("w"));
            var requests = h.broker.requests(ApiKeys.FIND_COORDINATOR);
            assertEquals(2, requests.size());
            assertEquals(4, requests.get(0).version());
            var batched = (FindCoordinatorRequestData) requests.get(0).body();
            assertEquals(List.of("g1", "g2"), batched.coordinatorKeys());
            assertEquals(0, batched.keyType(), "a group coordinator was asked for");
            assertEquals(3, requests.get(1).version());
            assertEquals(TXN, ((FindCoordinatorRequestData) requests.get(1).body()).key());
            assertEquals(1, ((FindCoordinatorRequestData) requests.get(1).body()).keyType(), "a transaction coordinator was asked for");
            var report = h.report(CoordinatorDiscoveryReport.class);
            var first = report.lookup("w", new ActionRef(v4));
            assertEquals(List.of("g1", "g2"), first.keys().stream().map(CoordinatorDiscoveryReport.Key::key).toList());
            assertTrue(first.keys().stream().allMatch(k -> k.error() == 0 && k.node() == 0 && k.endpoint().equals(h.broker.address())), String.valueOf(first));
            assertEquals(CoordinatorKind.TRANSACTION, report.lookup("w", new ActionRef(v3)).kind());
        }
    }

    @Test @SourceVerifies(LookupCoordinator.class)
    void aCoordinatorThatIsNotAvailableIsReportedWithItsCodeAndNoEndpointAndARetryIsRecordedOnlyWhenThePlanAsksForIt() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w"))) {
            refuseLookups(h, Errors.COORDINATOR_NOT_AVAILABLE);
            h.run(new Open("w"));
            var refused = h.run(lookup(CoordinatorKind.GROUP, 3, false, GROUP));
            var port = Integer.parseInt(h.broker.address().substring(h.broker.address().indexOf(':') + 1));
            var loading = new AtomicInteger(2);
            h.broker.on(ApiKeys.FIND_COORDINATOR, received -> loading.getAndUpdate(n -> Math.max(0, n - 1)) > 0
                    ? new FindCoordinatorResponseData().setErrorCode(Errors.COORDINATOR_LOAD_IN_PROGRESS.code()).setNodeId(-1).setHost("").setPort(-1)
                    : new FindCoordinatorResponseData().setNodeId(0).setHost("127.0.0.1").setPort(port));
            var retried = h.run(lookup(CoordinatorKind.GROUP, 3, true, GROUP));
            h.run(new Close("w"));
            assertEquals(3, h.broker.requests(ApiKeys.FIND_COORDINATOR).size() - 1, "one refused request, then two loading answers and the answer that named the coordinator");
            var report = h.report(CoordinatorDiscoveryReport.class);
            var none = report.lookup("w", new ActionRef(refused));
            assertEquals(1, none.attempts());
            assertEquals(Errors.COORDINATOR_NOT_AVAILABLE.code(), none.key(GROUP).error());
            assertTrue(none.key(GROUP).node() == -1 && none.key(GROUP).endpoint().isEmpty(), "a refused lookup advertises no endpoint: " + none);
            var again = report.lookup("w", new ActionRef(retried));
            assertEquals(3, again.attempts());
            assertEquals(List.of((int) Errors.COORDINATOR_LOAD_IN_PROGRESS.code(), (int) Errors.COORDINATOR_LOAD_IN_PROGRESS.code()), again.precedingErrors());
            assertEquals(0, again.key(GROUP).error());
        }
    }

    // ---- InitAtCoordinator -------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(InitAtCoordinator.class)
    void initializationIsSentOnANewConnectionToTheEndpointTheLookupAdvertisedAndTheAnswerIsReported() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w")).transactional()) {
            h.run(new Open("w"));
            var found = h.run(lookup(CoordinatorKind.TRANSACTION, 4, false, TXN));
            h.broker.awaitConnections(1);
            int before = h.broker.connections();
            var init = h.run(new InitAtCoordinator("w", new ActionRef(found), TXN, CoordinatorRoute.ADVERTISED, 5_000));
            h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> new InitProducerIdResponseData().setErrorCode(Errors.NOT_COORDINATOR.code()).setProducerId(-1).setProducerEpoch((short) -1));
            var refused = h.run(new InitAtCoordinator("w", new ActionRef(found), TXN, CoordinatorRoute.ADVERTISED, 5_000));
            h.run(new Close("w"));
            h.broker.awaitConnections(before + 2);
            assertEquals(before + 2, h.broker.connections(), "each initialization used a connection of its own");
            var requests = h.broker.requests(ApiKeys.INIT_PRODUCER_ID);
            assertEquals(1, requests.get(0).version());
            assertEquals(TXN, ((InitProducerIdRequestData) requests.get(0).body()).transactionalId());
            assertEquals(-1L, ((InitProducerIdRequestData) requests.get(0).body()).producerId());
            var report = h.report(CoordinatorDiscoveryReport.class);
            var ok = report.init("w", new ActionRef(init));
            assertTrue(ok.error() == 0 && ok.node() == 0 && ok.endpoint().equals(h.broker.address()) && ok.lookup().equals(found), String.valueOf(ok));
            assertEquals(Errors.NOT_COORDINATOR.code(), report.init("w", new ActionRef(refused)).error());
        }
    }

    @Test @SourceVerifies(InitAtCoordinator.class)
    void aLookupThatNamedNoCoordinatorLeavesNothingToInitializeAgainstAndSendsNoRequest() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w")).transactional()) {
            refuseLookups(h, Errors.COORDINATOR_NOT_AVAILABLE);
            h.run(new Open("w"));
            var found = h.run(lookup(CoordinatorKind.TRANSACTION, 4, false, TXN));
            assertThrows(IllegalStateException.class, () -> h.run(new InitAtCoordinator("w", new ActionRef(found), TXN, CoordinatorRoute.ADVERTISED, 5_000)));
            h.run(new Close("w"));
            assertTrue(h.broker.requests(ApiKeys.INIT_PRODUCER_ID).isEmpty(), "an initialization was sent with no coordinator advertised");
            assertTrue(h.report(CoordinatorDiscoveryReport.class).inits().isEmpty());
        }
    }

    @Test @SourceVerifies(InitAtCoordinator.class)
    void theOtherRouteSendsTheInitializationToTheOneBrokerTheDirectoryNamesBesidesTheCoordinatorAndRefusesAnAmbiguousDirectory() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w")).transactional(); var other = new FakeBroker(SourceHarness.TOPIC, 1)) {
            other.on(ApiKeys.INIT_PRODUCER_ID, received -> new InitProducerIdResponseData().setErrorCode(Errors.NOT_COORDINATOR.code()).setProducerId(-1).setProducerEpoch((short) -1));
            h.run(new Open("w"));
            var found = h.run(lookup(CoordinatorKind.TRANSACTION, 4, false, TXN));
            // a single-broker directory names no other broker: the route is refused and nothing is sent
            assertThrows(IllegalStateException.class, () -> h.run(new InitAtCoordinator("w", new ActionRef(found), TXN, CoordinatorRoute.OTHER, 5_000)));
            assertTrue(h.broker.requests(ApiKeys.INIT_PRODUCER_ID).isEmpty() && other.requests(ApiKeys.INIT_PRODUCER_ID).isEmpty());
            // a directory of two brokers: the coordinator (node 0, advertised by the lookup) and one other
            h.broker.advertiseBroker(1, other.address());
            var init = h.run(new InitAtCoordinator("w", new ActionRef(found), TXN, CoordinatorRoute.OTHER, 5_000));
            // a directory of three brokers makes "the other" ambiguous: refused, and nothing more is sent
            h.broker.advertiseBroker(2, "127.0.0.1:1");
            assertThrows(IllegalStateException.class, () -> h.run(new InitAtCoordinator("w", new ActionRef(found), TXN, CoordinatorRoute.OTHER, 5_000)));
            h.run(new Close("w"));
            assertTrue(h.broker.requests(ApiKeys.INIT_PRODUCER_ID).isEmpty(), "the coordinator was not the broker asked");
            var sent = other.requests(ApiKeys.INIT_PRODUCER_ID);
            assertEquals(1, sent.size());
            assertEquals(1, sent.get(0).version());
            assertEquals(TXN, ((InitProducerIdRequestData) sent.get(0).body()).transactionalId());
            var receipt = h.report(CoordinatorDiscoveryReport.class).init("w", new ActionRef(init));
            assertTrue(receipt.node() == 1 && receipt.endpoint().equals(other.address()) && receipt.error() == Errors.NOT_COORDINATOR.code(), String.valueOf(receipt));
        }
    }

    // ---- BindGroupCoordinator ----------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(BindGroupCoordinator.class)
    void bindingMovesTheMembersConnectionToTheAdvertisedCoordinatorAndReportsTheBinding() throws Exception {
        var actors = List.of(Actor.wire("w"), Actor.classicGroupWire("gw", GROUP));
        try (var h = new SourceHarness(actors, openClose("w", "gw"))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("w"));
            h.run(new Open("gw"));
            var found = h.run(lookup(CoordinatorKind.GROUP, 4, false, GROUP));
            h.broker.awaitConnections(2);
            int before = h.broker.connections();
            var bound = h.run(new BindGroupCoordinator("gw", "w", new ActionRef(found), 5_000));
            h.broker.awaitConnections(before + 1);
            assertEquals(before + 1, h.broker.connections(), "the member moved to a connection of its own to the advertised coordinator");
            var joined = h.run(group("gw", GroupOperation.JOIN));
            h.run(new Close("w"));
            h.run(new Close("gw"));
            var binding = h.report(CoordinatorDiscoveryReport.class).groupBinding("gw", new ActionRef(bound));
            assertTrue(binding.lookupActor().equals("w") && binding.lookup().equals(found) && binding.group().equals(GROUP) && binding.node() == 0
                    && binding.endpoint().equals(h.broker.address()), String.valueOf(binding));
            assertEquals(List.of(0), response(h, joined).errors());
            assertTrue(h.broker.requests(ApiKeys.JOIN_GROUP).stream().allMatch(r -> ((JoinGroupRequestData) r.body()).groupId().equals(GROUP)));
        }
    }

    @Test @SourceVerifies(BindGroupCoordinator.class)
    void aLookupThatAdvertisedNoCoordinatorIsNotBoundAndLeavesNoBindingReceipt() throws Exception {
        var actors = List.of(Actor.wire("w"), Actor.classicGroupWire("gw", GROUP));
        try (var h = new SourceHarness(actors, openClose("w", "gw"))) {
            refuseLookups(h, Errors.COORDINATOR_NOT_AVAILABLE);
            h.run(new Open("w"));
            h.run(new Open("gw"));
            var found = h.run(lookup(CoordinatorKind.GROUP, 4, false, GROUP));
            h.broker.awaitConnections(2);
            int before = h.broker.connections();
            assertThrows(IllegalStateException.class, () -> h.run(new BindGroupCoordinator("gw", "w", new ActionRef(found), 5_000)));
            assertEquals(before, h.broker.connections(), "no connection was made to a coordinator that was never advertised");
            h.run(new Close("w"));
            h.run(new Close("gw"));
            assertTrue(h.report(CoordinatorDiscoveryReport.class).groupBindings().isEmpty());
        }
    }

    // ---- EstablishRouting --------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(EstablishRouting.class)
    void routingAsksForTheGroupCoordinatorThenTheTransactionCoordinatorAndReportsBothAnswersAsTheyCame() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w"))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("w"));
            var routed = h.run(new EstablishRouting("w", GROUP, TXN, 5_000));
            h.broker.on(ApiKeys.FIND_COORDINATOR, received -> ((FindCoordinatorRequestData) received.body()).keyType() == 1
                    ? new FindCoordinatorResponseData().setErrorCode(Errors.COORDINATOR_NOT_AVAILABLE.code()).setNodeId(-1).setHost("").setPort(-1)
                    : new FindCoordinatorResponseData().setNodeId(0).setHost("127.0.0.1").setPort(Integer.parseInt(h.broker.address().substring(h.broker.address().indexOf(':') + 1))));
            var partial = h.run(new EstablishRouting("w", GROUP, TXN, 5_000));
            h.run(new Close("w"));
            var asked = h.broker.requests(ApiKeys.FIND_COORDINATOR).stream().map(r -> (FindCoordinatorRequestData) r.body()).toList();
            assertEquals(List.of(0, 1, 0, 1), asked.stream().map(r -> (int) r.keyType()).toList());
            assertEquals(List.of(GROUP, TXN, GROUP, TXN), asked.stream().map(FindCoordinatorRequestData::key).toList());
            assertEquals(ActorWireReport.Kind.ROUTING, response(h, routed).kind());
            assertEquals(List.of(0, 0), response(h, routed).errors());
            assertEquals(List.of(0, (int) Errors.COORDINATOR_NOT_AVAILABLE.code()), response(h, partial).errors(), "the refused transaction route is reported, not repaired");
        }
    }

    // ---- GroupExchange -----------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(GroupExchange.class)
    void everyGroupOperationSendsItsRequestWithTheMemberIdentityTheCoordinatorAssignedAndReportsTheAnswer() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.classicGroupWire("gw", GROUP)), openClose("gw"))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("gw"));
            h.broker.awaitConnections(1);
            int before = h.broker.connections();
            var discover = h.run(group("gw", GroupOperation.DISCOVER));
            h.broker.awaitConnections(before + 1);
            assertEquals(before + 1, h.broker.connections(), "discovery moved to a fresh connection to the coordinator it was told");
            var join = h.run(group("gw", GroupOperation.JOIN));
            var sync = h.run(group("gw", GroupOperation.SYNC));
            var heartbeat = h.run(group("gw", GroupOperation.HEARTBEAT));
            var committed = h.run(commit("gw", 7, false));
            var fetched = h.run(group("gw", GroupOperation.FETCH));
            var leave = h.run(group("gw", GroupOperation.LEAVE));
            h.run(new Close("gw"));

            var find = (FindCoordinatorRequestData) h.broker.requests(ApiKeys.FIND_COORDINATOR).get(0).body();
            assertTrue(find.key().equals(GROUP) && find.keyType() == 0);
            var joins = h.broker.requests(ApiKeys.JOIN_GROUP).stream().map(r -> (JoinGroupRequestData) r.body()).toList();
            assertEquals(List.of("", "member-1"), joins.stream().map(JoinGroupRequestData::memberId).toList(), "the first join names no member; the second names the one the coordinator assigned");
            assertTrue(joins.stream().allMatch(j -> j.groupId().equals(GROUP) && j.protocolType().equals("consumer")));
            var syncRequest = (SyncGroupRequestData) h.broker.requests(ApiKeys.SYNC_GROUP).get(0).body();
            assertTrue(syncRequest.memberId().equals("member-1") && syncRequest.generationId() == 1 && syncRequest.groupId().equals(GROUP), String.valueOf(syncRequest));
            var beat = (HeartbeatRequestData) h.broker.requests(ApiKeys.HEARTBEAT).get(0).body();
            assertTrue(beat.memberId().equals("member-1") && beat.generationId() == 1 && beat.groupId().equals(GROUP), String.valueOf(beat));
            var offsetCommit = (OffsetCommitRequestData) h.broker.requests(ApiKeys.OFFSET_COMMIT).get(0).body();
            assertTrue(offsetCommit.memberId().equals("member-1") && offsetCommit.generationIdOrMemberEpoch() == 1 && offsetCommit.groupId().equals(GROUP));
            var partition = offsetCommit.topics().get(0).partitions().get(0);
            assertTrue(offsetCommit.topics().get(0).name().equals(SourceHarness.TOPIC) && partition.partitionIndex() == 0 && partition.committedOffset() == 7);
            var fetch = (OffsetFetchRequestData) h.broker.requests(ApiKeys.OFFSET_FETCH).get(0).body();
            assertEquals(7, h.broker.requests(ApiKeys.OFFSET_FETCH).get(0).version(), "the exact version the group wire states");
            assertTrue(fetch.groupId().equals(GROUP) && fetch.topics().get(0).partitionIndexes().equals(List.of(0)), String.valueOf(fetch));
            assertEquals("member-1", ((LeaveGroupRequestData) h.broker.requests(ApiKeys.LEAVE_GROUP).get(0).body()).memberId());

            for (var id : List.of(discover, join, sync, heartbeat, committed, leave)) {
                assertEquals(List.of(0), response(h, id).errors());
                assertEquals(ActorWireReport.Kind.GROUP, response(h, id).kind());
            }
            assertEquals(OptionalLong.of(7), response(h, fetched).offset(), "the offset reported is the one the coordinator stored for the commit it received");
        }
    }

    @Test @SourceVerifies(GroupExchange.class)
    void aCoordinatorThatRefusesACommitOrIsRebalancingOrAssignsAMemberIdIsReportedWithItsCodeAndTheOffsetIsNotMadeUp() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.classicGroupWire("gw", GROUP)), openClose("gw"))) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("gw"));
            h.run(group("gw", GroupOperation.DISCOVER));
            var phaseOne = h.run(group("gw", GroupOperation.JOIN_PHASE_ONE));
            h.run(group("gw", GroupOperation.JOIN));
            peer.rebalanceOnNextHeartbeat();
            var rebalancing = h.run(group("gw", GroupOperation.HEARTBEAT));
            peer.refuseCommitsWith(Errors.GROUP_AUTHORIZATION_FAILED);
            var refused = h.run(commit("gw", 7, false));
            var memberless = h.run(commit("gw", 8, true));
            var fetched = h.run(group("gw", GroupOperation.FETCH));
            h.run(new Close("gw"));
            assertEquals(List.of((int) Errors.MEMBER_ID_REQUIRED.code()), response(h, phaseOne).errors());
            assertEquals(List.of((int) Errors.REBALANCE_IN_PROGRESS.code()), response(h, rebalancing).errors());
            assertEquals(List.of((int) Errors.GROUP_AUTHORIZATION_FAILED.code()), response(h, refused).errors());
            var commits = h.broker.requests(ApiKeys.OFFSET_COMMIT).stream().map(r -> (OffsetCommitRequestData) r.body()).toList();
            assertTrue(commits.get(1).memberId().isEmpty() && commits.get(1).generationIdOrMemberEpoch() == -1, "a memberless commit carries no member identity");
            assertEquals(List.of((int) Errors.GROUP_AUTHORIZATION_FAILED.code()), response(h, memberless).errors());
            assertTrue(response(h, fetched).offset().isEmpty(), "nothing was stored, so no offset is reported: " + response(h, fetched));
        }
    }

    // ---- BatchOffsetFetch --------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(BatchOffsetFetch.class)
    void oneBatchedFetchNamesEveryGroupAndReportsEachGroupsOwnAnswerInTheOrderAsked() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.classicGroupWire("gw", GROUP)), openClose("gw"))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).committed("g1", 0, 5).committed("g2", 0, 11);
            h.run(new Open("gw"));
            h.run(group("gw", GroupOperation.DISCOVER));
            var batch = h.run(new BatchOffsetFetch("gw", 0, List.of("g2", "g1"), 5_000));
            h.run(new Close("gw"));
            var requests = h.broker.requests(ApiKeys.OFFSET_FETCH);
            assertEquals(1, requests.size());
            assertEquals(8, requests.get(0).version(), "the batched form is the exact v8");
            var groups = ((OffsetFetchRequestData) requests.get(0).body()).groups();
            assertEquals(List.of("g2", "g1"), groups.stream().map(OffsetFetchRequestData.OffsetFetchRequestGroup::groupId).toList());
            assertTrue(groups.stream().allMatch(g -> g.topics().get(0).name().equals(SourceHarness.TOPIC) && g.topics().get(0).partitionIndexes().equals(List.of(0))));
            var receipt = h.report(BatchOffsetFetchReport.class).receipt("gw", new ActionRef(batch));
            assertEquals(List.of(new GroupOffsetResult("g2", 0, OptionalLong.of(11)), new GroupOffsetResult("g1", 0, OptionalLong.of(5))), receipt.groups());
        }
    }

    @Test @SourceVerifies(BatchOffsetFetch.class)
    void aGroupTheCoordinatorRefusesIsReportedWithItsCodeAndNoOffsetWhileTheOtherGroupKeepsItsOwnAnswer() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.classicGroupWire("gw", GROUP)), openClose("gw"))) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC).committed("g1", 0, 5);
            peer.failFetchesOfGroup("g2", Errors.GROUP_AUTHORIZATION_FAILED);
            h.run(new Open("gw"));
            h.run(group("gw", GroupOperation.DISCOVER));
            var batch = h.run(new BatchOffsetFetch("gw", 0, List.of("g1", "g2"), 5_000));
            h.run(new Close("gw"));
            var receipt = h.report(BatchOffsetFetchReport.class).receipt("gw", new ActionRef(batch));
            assertEquals(List.of(new GroupOffsetResult("g1", 0, OptionalLong.of(5)), new GroupOffsetResult("g2", Errors.GROUP_AUTHORIZATION_FAILED.code(), OptionalLong.empty())), receipt.groups());
        }
    }

    @Test @SourceVerifies(BatchOffsetFetch.class)
    void aGroupThatHoldsNoCommitIsReportedAsAnswerCleanWithNoOffsetNotAsAFailureOrAnOffsetOfMinusOne() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.classicGroupWire("gw", GROUP)), openClose("gw"))) {
            // g2 has never committed: a coordinator answers it with no error and the offset -1, and that is a legitimate answer.
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).committed("g1", 0, 5);
            h.run(new Open("gw"));
            h.run(group("gw", GroupOperation.DISCOVER));
            var batch = h.run(new BatchOffsetFetch("gw", 0, List.of("g1", "g2"), 5_000));
            h.run(new Close("gw"));
            var receipt = h.report(BatchOffsetFetchReport.class).receipt("gw", new ActionRef(batch));
            assertEquals(List.of(new GroupOffsetResult("g1", 0, OptionalLong.of(5)), new GroupOffsetResult("g2", 0, OptionalLong.empty())), receipt.groups());
            assertTrue(receipt.groups().get(1).uncommitted(), "no commit is distinct from a refusal (an error code) and from a commit");
            assertTrue(!receipt.groups().get(0).uncommitted());
        }
    }

    // ---- PartitionedOffsetCommit / PartitionedOffsetFetch ------------------------------------------------------------------------------

    @Test @SourceVerifies(PartitionedOffsetCommit.class)
    void oneMemberlessCommitNamesEveryPartitionAndTheReceiptCarriesEachPartitionsOwnAnswerWhileARefusedOrIncompleteAnswerIsNeverASuccess() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.classicGroupWire("gw", GROUP)), openClose("gw"))) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("gw"));
            h.run(group("gw", GroupOperation.DISCOVER));
            var commit = h.run(new PartitionedOffsetCommit("gw", List.of(new CommitOffset(1, 7), new CommitOffset(0, 3)), 5_000));
            peer.refuseCommitsWith(Errors.GROUP_AUTHORIZATION_FAILED);
            var refused = h.run(new PartitionedOffsetCommit("gw", List.of(new CommitOffset(0, 9)), 5_000));
            // an answer that names only one of the two partitions asked about is no answer for the other
            h.broker.on(ApiKeys.OFFSET_COMMIT, received -> new OffsetCommitResponseData().setTopics(List.of(new OffsetCommitResponseData.OffsetCommitResponseTopic().setName(SourceHarness.TOPIC)
                    .setPartitions(List.of(new OffsetCommitResponseData.OffsetCommitResponsePartition().setPartitionIndex(0))))));
            assertThrows(IllegalStateException.class, () -> h.run(new PartitionedOffsetCommit("gw", List.of(new CommitOffset(0, 1), new CommitOffset(1, 2)), 5_000)));
            h.run(new Close("gw"));
            var requests = h.broker.requests(ApiKeys.OFFSET_COMMIT);
            assertEquals(3, requests.size(), "each action was one request, never split per partition");
            assertEquals(7, requests.get(0).version());
            var body = (OffsetCommitRequestData) requests.get(0).body();
            assertEquals(GROUP, body.groupId());
            assertEquals(-1, body.generationIdOrMemberEpoch(), "a memberless commit carries no generation");
            assertEquals("", body.memberId());
            assertEquals(SourceHarness.TOPIC, body.topics().get(0).name());
            assertEquals(List.of(1, 0), body.topics().get(0).partitions().stream().map(OffsetCommitRequestData.OffsetCommitRequestPartition::partitionIndex).toList());
            assertEquals(List.of(7L, 3L), body.topics().get(0).partitions().stream().map(OffsetCommitRequestData.OffsetCommitRequestPartition::committedOffset).toList());
            var report = h.report(PartitionedOffsetReport.class);
            assertEquals(List.of(new PartitionOffsetResult(1, 7, 0, false), new PartitionOffsetResult(0, 3, 0, false)), report.receipt("gw", new ActionRef(commit)).results());
            assertEquals(List.of(new PartitionOffsetResult(0, 9, Errors.GROUP_AUTHORIZATION_FAILED.code(), false)), report.receipt("gw", new ActionRef(refused)).results(),
                    "a refused commit is reported with its code");
            assertEquals(2, report.receipts().size(), "the incomplete answer left no receipt");
        }
    }

    @Test @SourceVerifies(PartitionedOffsetFetch.class)
    void oneFetchNamesEveryPartitionAndReportsEachCommitAnUncommittedPartitionAsAbsentAndAGroupRefusalOnEveryPartition() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.classicGroupWire("gw", GROUP)), openClose("gw"))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).committed(GROUP, 0, 5);
            h.run(new Open("gw"));
            h.run(group("gw", GroupOperation.DISCOVER));
            var fetch = h.run(new PartitionedOffsetFetch("gw", List.of(1, 0), 5_000));
            h.broker.on(ApiKeys.OFFSET_FETCH, received -> new OffsetFetchResponseData().setErrorCode(Errors.GROUP_AUTHORIZATION_FAILED.code()));
            var refused = h.run(new PartitionedOffsetFetch("gw", List.of(0, 1), 5_000));
            h.broker.on(ApiKeys.OFFSET_FETCH, received -> new OffsetFetchResponseData().setTopics(List.of(new OffsetFetchResponseData.OffsetFetchResponseTopic().setName(SourceHarness.TOPIC)
                    .setPartitions(List.of(new OffsetFetchResponseData.OffsetFetchResponsePartition().setPartitionIndex(0).setCommittedOffset(5).setCommittedLeaderEpoch(-1).setMetadata(""))))));
            assertThrows(IllegalStateException.class, () -> h.run(new PartitionedOffsetFetch("gw", List.of(0, 1), 5_000)), "a partition the answer does not name is not reported");
            h.run(new Close("gw"));
            var requests = h.broker.requests(ApiKeys.OFFSET_FETCH);
            assertEquals(3, requests.size(), "each action was one request, never split per partition");
            assertEquals(7, requests.get(0).version());
            var body = (OffsetFetchRequestData) requests.get(0).body();
            assertEquals(GROUP, body.groupId());
            assertEquals(SourceHarness.TOPIC, body.topics().get(0).name());
            assertEquals(List.of(1, 0), body.topics().get(0).partitionIndexes(), "the partitions are asked for in the order declared");
            var report = h.report(PartitionedOffsetReport.class);
            assertEquals(List.of(new PartitionOffsetResult(1, -1, 0, true), new PartitionOffsetResult(0, 5, 0, false)), report.receipt("gw", new ActionRef(fetch)).results(),
                    "a partition with no commit answers absent, with no error and no offset");
            assertEquals(List.of(new PartitionOffsetResult(0, -1, Errors.GROUP_AUTHORIZATION_FAILED.code(), false), new PartitionOffsetResult(1, -1, Errors.GROUP_AUTHORIZATION_FAILED.code(), false)),
                    report.receipt("gw", new ActionRef(refused)).results(), "a refused group is an error on every partition, not an absence");
            assertEquals(2, report.receipts().size());
        }
    }

    // ---- StableOffsetFetch -------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(StableOffsetFetch.class)
    void aStableFetchAsksForStableOffsetsAndReportsAnUnstableAnswerUnlessThePlanRetriesItWithinItsBudget() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.classicGroupWire("gw", GROUP)), openClose("gw"))) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC).committed(GROUP, 0, 4);
            h.run(new Open("gw"));
            h.run(group("gw", GroupOperation.DISCOVER));
            var stable = h.run(new StableOffsetFetch("gw", 5_000, false));
            peer.unstableOffsetsFor(1);
            var unstable = h.run(new StableOffsetFetch("gw", 5_000, false));
            peer.unstableOffsetsFor(2);
            var retried = h.run(new StableOffsetFetch("gw", 5_000, true));
            h.run(new Close("gw"));
            var requests = h.broker.requests(ApiKeys.OFFSET_FETCH).stream().map(r -> (OffsetFetchRequestData) r.body()).toList();
            assertEquals(5, requests.size(), "one stable fetch, one unstable fetch, and an unstable fetch retried twice before it was stable");
            assertTrue(requests.stream().allMatch(OffsetFetchRequestData::requireStable), "every fetch asked for stable offsets");
            var receipts = h.report(ProducerOutcomeReport.class).receipts();
            var first = (ProducerOutcomeReport.StableOffset) receipts.stream().filter(r -> r.action().equals(stable)).findFirst().orElseThrow();
            assertTrue(first.topError() == 0 && first.partitionError() == 0 && first.offset().equals(OptionalLong.of(4)) && first.attempts() == 1, String.valueOf(first));
            var second = (ProducerOutcomeReport.StableOffset) receipts.stream().filter(r -> r.action().equals(unstable)).findFirst().orElseThrow();
            assertTrue(second.partitionError() == Errors.UNSTABLE_OFFSET_COMMIT.code() && second.offset().isEmpty() && second.attempts() == 1, "an unstable answer is reported, not retried: " + second);
            var third = (ProducerOutcomeReport.StableOffset) receipts.stream().filter(r -> r.action().equals(retried)).findFirst().orElseThrow();
            assertTrue(third.partitionError() == 0 && third.offset().equals(OptionalLong.of(4)) && third.attempts() == 3, String.valueOf(third));
        }
    }

    // ---- MemberRequest / AwaitMemberRequest --------------------------------------------------------------------------------------------

    private static final class Members implements AutoCloseable {
        final SourceHarness h;
        final ConsumerPeer peer;
        Members() throws Exception {
            h = new SourceHarness(List.of(Actor.classicGroupWire("a", GROUP), Actor.classicGroupWire("b", GROUP)), openClose("a", "b"));
            peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("a"));
            h.run(new Open("b"));
            h.run(group("a", GroupOperation.DISCOVER));
            h.run(group("a", GroupOperation.JOIN));
            h.run(group("b", GroupOperation.DISCOVER));
        }
        void closeActors() throws Exception { h.run(new Close("a")); h.run(new Close("b")); }
        @Override public void close() throws java.io.IOException { h.close(); }
    }

    @Test @SourceVerifies(MemberRequest.class)
    void aMemberRequestCarriesAnotherActorsMemberIdentityOnItsOwnConnectionAndReportsTheAnswer() throws Exception {
        try (var m = new Members()) {
            var h = m.h;
            var join = h.run(new MemberRequest("b", MemberOperation.JOIN, "a", "", false, 5_000));
            var leave = h.run(new MemberRequest("b", MemberOperation.LEAVE, "a", "", false, 5_000));
            m.closeActors();
            var joins = h.broker.requests(ApiKeys.JOIN_GROUP).stream().map(r -> (JoinGroupRequestData) r.body()).toList();
            assertEquals("member-1", joins.get(joins.size() - 1).memberId(), "the join named the identity of the other actor");
            assertEquals("member-1", ((LeaveGroupRequestData) h.broker.requests(ApiKeys.LEAVE_GROUP).get(0).body()).memberId());
            var report = h.report(OutstandingRequestReport.class);
            var joined = report.member("b", new ActionRef(join));
            assertTrue(joined.error() == 0 && joined.member().equals("member-1") && joined.joinedMember().equals("member-1") && joined.joinedGeneration().isPresent(), String.valueOf(joined));
            var left = report.member("b", new ActionRef(leave));
            assertTrue(left.error() == 0 && left.joinedMember().isEmpty() && left.generation().isEmpty(), String.valueOf(left));
        }
    }

    @Test @SourceVerifies({MemberRequest.class, AwaitMemberRequest.class})
    void anOutstandingMemberRequestReturnsWhileTheCoordinatorHoldsItsAnswerAndTheAwaitReportsTheAnswerOnceItIsReleased() throws Exception {
        try (var m = new Members()) {
            var h = m.h;
            var release = new CountDownLatch(1);
            h.broker.on(ApiKeys.HEARTBEAT, received -> {
                try { release.await(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
                return new HeartbeatResponseData();
            });
            var started = h.run(new MemberRequest("b", MemberOperation.HEARTBEAT, "a", "a", true, 5_000));
            h.broker.awaitRequests(ApiKeys.HEARTBEAT, 1);
            // The action returned while the heartbeat is unanswered: that is what outstanding means, and nothing is reported until it is released.
            release.countDown();
            h.run(new AwaitMemberRequest("b", new ActionRef(started)));
            m.closeActors();
            var beat = (HeartbeatRequestData) h.broker.requests(ApiKeys.HEARTBEAT).get(0).body();
            assertTrue(beat.memberId().equals("member-1") && beat.generationId() == 1 && beat.groupId().equals(GROUP), "the heartbeat carried the identity and generation of the other actor: " + beat);
            var receipt = h.report(OutstandingRequestReport.class).member("b", new ActionRef(started));
            assertTrue(receipt.error() == 0 && receipt.generation().equals(OptionalInt.of(1)) && receipt.member().equals("member-1"), String.valueOf(receipt));
        }
    }

    @Test @SourceVerifies({MemberRequest.class, AwaitMemberRequest.class})
    void aCoordinatorThatDoesNotKnowTheMemberAnswersTheAwaitedRequestWithThatCodeNeverAsAPass() throws Exception {
        try (var m = new Members()) {
            var h = m.h;
            var release = new CountDownLatch(1);
            h.broker.on(ApiKeys.HEARTBEAT, received -> {
                try { release.await(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
                return new HeartbeatResponseData().setErrorCode(Errors.UNKNOWN_MEMBER_ID.code());
            });
            var started = h.run(new MemberRequest("b", MemberOperation.HEARTBEAT, "a", "a", true, 5_000));
            h.broker.awaitRequests(ApiKeys.HEARTBEAT, 1);
            release.countDown();
            h.run(new AwaitMemberRequest("b", new ActionRef(started)));
            m.closeActors();
            assertEquals(Errors.UNKNOWN_MEMBER_ID.code(), h.report(OutstandingRequestReport.class).member("b", new ActionRef(started)).error());
        }
    }
}
