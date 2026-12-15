// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.AddOffsetsToTxnRequestData;
import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.FindCoordinatorResponseData;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ShareCoordinatorReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Source verification of the two lookup-and-probe kinds that need more than one topic or more than one coordinator from the peer: the
 * paired exact-version probe (a transactional identity and group enrolment per leg, then the measured request on a fresh connection)
 * and the share-coordinator lookup (Metadata v12, then the share key and the group). Each is judged on the requests that reached the
 * peer and on the receipt reported; a peer that refuses an identity, rejects the tagged leg or advertises one coordinator for both
 * keys must leave a receipt that shows it, or none.
 */
class ProtocolProbeSourceVerificationTest {
    private static final UnknownBodyTag TAG = new UnknownBodyTag(65000, "unknown-extension".getBytes(StandardCharsets.UTF_8));

    private static List<Action> openClose(String... actors) {
        var actions = new ArrayList<Action>();
        for (var actor : actors) actions.add(new Open(actor));
        for (var actor : actors) actions.add(new Close(actor));
        return actions;
    }
    private static String hex(Uuid id) { return String.format("%016x%016x", id.getMostSignificantBits(), id.getLeastSignificantBits()); }
    private static int port(FakeBroker broker) { return Integer.parseInt(broker.address().substring(broker.address().indexOf(':') + 1)); }

    private static SourceHarness probing() throws Exception {
        var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w")).transactional();
        h.broker.advertiseTopic("plain").advertiseTopic("tagged");
        return h;
    }

    private static boolean carriesTag(FakeBroker.Received received) {
        var tags = received.body().unknownTaggedFields();
        return tags.size() == 1 && tags.get(0).tag() == TAG.id() && java.util.Arrays.equals(tags.get(0).data(), TAG.payload());
    }

    // ---- ProtocolProbePair -------------------------------------------------------------------------------------------------------------

    @Test @SourceVerifies(ProtocolProbePair.class)
    void aProduceProbeEstablishesAnIdentityPerLegThenSendsTheMeasuredProduceToTheLeaderCarryingTheUnknownTagOnlyInTheTaggedLeg() throws Exception {
        try (var h = probing()) {
            h.run(new Open("w"));
            var probe = h.run(new ProtocolProbePair("w", 0, 9, ProbeRoute.LEADER, "plain", "tagged", TAG, 5_000));
            h.run(new Close("w"));
            var produces = h.broker.requests(ApiKeys.PRODUCE);
            assertEquals(2, produces.size(), "the measured request is sent once per leg and never retried");
            assertTrue(produces.stream().allMatch(r -> r.version() == 9), "the exact Produce version of the cell");
            assertTrue(!carriesTag(produces.get(0)) && ((ProduceRequestData) produces.get(0).body()).unknownTaggedFields().isEmpty(), "the plain leg carries no tag");
            assertTrue(carriesTag(produces.get(1)), "the tagged leg carries exactly the declared tag");
            assertEquals(List.of("plain-transaction", "tagged-transaction"), produces.stream().map(r -> ((ProduceRequestData) r.body()).transactionalId()).toList());
            assertEquals(List.of("plain", "tagged"), produces.stream().map(r -> ((ProduceRequestData) r.body()).topicData().iterator().next().name()).toList());
            for (var key : List.of(ApiKeys.INIT_PRODUCER_ID, ApiKeys.ADD_PARTITIONS_TO_TXN, ApiKeys.ADD_OFFSETS_TO_TXN, ApiKeys.END_TXN))
                assertEquals(2, h.broker.requests(key).size(), "each leg established its own identity and enrolment: " + key);
            assertEquals(List.of("plain-transaction", "tagged-transaction"),
                    h.broker.requests(ApiKeys.INIT_PRODUCER_ID).stream().map(r -> ((InitProducerIdRequestData) r.body()).transactionalId()).toList());
            assertEquals(List.of("plain-group", "tagged-group"),
                    h.broker.requests(ApiKeys.ADD_OFFSETS_TO_TXN).stream().map(r -> ((AddOffsetsToTxnRequestData) r.body()).groupId()).toList());
            assertTrue(h.broker.requests(ApiKeys.END_TXN).stream().allMatch(r -> ((EndTxnRequestData) r.body()).committed()));
            assertEquals(List.of(3, 3), h.broker.requests(ApiKeys.API_VERSIONS).stream().map(r -> (int) r.version()).toList(), "a fresh connection per leg made the ordinary ApiVersions handshake first");
            var receipt = h.report(ProtocolProbeReport.class).receipt("w", new ActionRef(probe));
            var plain = receipt.plain();
            var tagged = receipt.tagged();
            assertEquals(Optional.empty(), plain.tag());
            assertEquals(Optional.of(TAG), tagged.tag());
            for (var leg : List.of(plain, tagged)) {
                assertTrue(leg.api() == 0 && leg.version() == 9 && leg.broker() == 0 && leg.endpoint().equals(h.broker.address()), String.valueOf(leg));
                assertTrue(leg.producerId() == SourceHarness.PRODUCER_ID && leg.producerEpoch() == 0, "the identity the coordinator issued");
                assertEquals(List.of(0), leg.responseCodes());
                assertEquals(List.of(0), leg.commitCodes());
                assertEquals(List.of(0, 0), leg.enrolCodes());
            }
            assertEquals(hex(h.broker.topicIdOf("plain")), plain.topicId(), "the topic ID the broker itself advertised");
            assertEquals(hex(h.broker.topicIdOf("tagged")), tagged.topicId());
            assertTrue(!plain.requestDigest().equals(tagged.requestDigest()), "the tag changed the serialized request");
        }
    }

    @Test @SourceVerifies(ProtocolProbePair.class)
    void anApiVersionsProbeUsesAFreshConnectionToTheBootstrapAndATaggedLegTheBrokerRejectsIsReportedWithItsCode() throws Exception {
        try (var h = probing()) {
            h.run(new Open("w"));
            var probe = h.run(new ProtocolProbePair("w", 18, 3, ProbeRoute.CONNECTION_LOCAL, "plain", "tagged", TAG, 5_000));
            h.run(new Close("w"));
            var asked = h.broker.requests(ApiKeys.API_VERSIONS);
            assertEquals(2, asked.size(), "one ApiVersions per leg, with no handshake of its own");
            assertTrue(asked.stream().allMatch(r -> r.version() == 3 && r.body() instanceof ApiVersionsRequestData));
            assertTrue(!carriesTag(asked.get(0)) && carriesTag(asked.get(1)));
            assertTrue(h.broker.requests(ApiKeys.PRODUCE).isEmpty(), "this cell measures no Produce");
            var receipt = h.report(ProtocolProbeReport.class).receipt("w", new ActionRef(probe));
            assertTrue(receipt.plain().broker() == -1 && receipt.tagged().broker() == -1 && receipt.plain().endpoint().equals(h.broker.address()), String.valueOf(receipt));
            assertEquals(List.of(0), receipt.plain().responseCodes());
        }
    }

    @Test @SourceVerifies(ProtocolProbePair.class)
    void aBrokerThatRejectsTheTaggedProduceIsReportedWithItsCodeAndACoordinatorThatIssuesNoIdentityLeavesNoReceiptAndSendsNoProduce() throws Exception {
        try (var h = probing()) {
            h.broker.on(ApiKeys.PRODUCE, received -> {
                var answer = h.acknowledgeProduce(received);
                if (carriesTag(received)) answer.responses().forEach(t -> t.partitionResponses().forEach(p -> p.setErrorCode(Errors.INVALID_REQUEST.code()).setBaseOffset(-1)));
                return answer;
            });
            h.run(new Open("w"));
            var probe = h.run(new ProtocolProbePair("w", 0, 9, ProbeRoute.LEADER, "plain", "tagged", TAG, 5_000));
            h.broker.on(ApiKeys.INIT_PRODUCER_ID, received -> new InitProducerIdResponseData().setErrorCode(Errors.COORDINATOR_NOT_AVAILABLE.code()).setProducerId(-1).setProducerEpoch((short) -1));
            int produced = h.broker.requests(ApiKeys.PRODUCE).size();
            assertThrows(IllegalStateException.class, () -> h.run(new ProtocolProbePair("w", 0, 9, ProbeRoute.LEADER, "plain", "tagged", TAG, 5_000)));
            h.run(new Close("w"));
            assertEquals(produced, h.broker.requests(ApiKeys.PRODUCE).size(), "no Produce was sent without an identity");
            var legs = h.report(ProtocolProbeReport.class).receipt("w", new ActionRef(probe));
            assertEquals(List.of(0), legs.plain().responseCodes());
            assertEquals(List.of((int) Errors.INVALID_REQUEST.code()), legs.tagged().responseCodes(), "the rejection is the receipt, not hidden");
            assertEquals(1, h.report(ProtocolProbeReport.class).receipts().size(), "the second probe left no receipt");
        }
    }

    // ---- ShareCoordinatorLookup --------------------------------------------------------------------------------------------------------

    private static final ShareCoordinatorKey KEY = new ShareCoordinatorKey("share-g", SourceHarness.TOPIC, 0);

    /** A coordinator directory in which the share key (key type 2) lives on node 1 and every other key on this peer. */
    private static void shareCoordinatorsApart(SourceHarness h) {
        int port = port(h.broker);
        h.broker.on(ApiKeys.FIND_COORDINATOR, received -> {
            var request = (FindCoordinatorRequestData) received.body();
            var data = new FindCoordinatorResponseData();
            for (var key : request.coordinatorKeys())
                data.coordinators().add(new FindCoordinatorResponseData.Coordinator().setKey(key).setNodeId(request.keyType() == 2 ? 1 : 0)
                        .setHost("127.0.0.1").setPort(request.keyType() == 2 ? 9099 : port));
            return data;
        });
    }

    @Test @SourceVerifies(ShareCoordinatorLookup.class)
    void theShareKeyIsBuiltFromTheTopicIdTheBrokerAdvertisedAndLookedUpThenTheGroupIsLookedUpAndBothAnswersAreReported() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w"))) {
            shareCoordinatorsApart(h);
            h.run(new Open("w"));
            var lookup = h.run(new ShareCoordinatorLookup("w", KEY, 5_000));
            h.run(new Close("w"));
            var metadata = h.broker.requests(ApiKeys.METADATA);
            assertEquals(1, metadata.size());
            assertEquals(12, metadata.get(0).version(), "the topic ID comes from an exact Metadata v12");
            assertEquals(List.of(SourceHarness.TOPIC), ((MetadataRequestData) metadata.get(0).body()).topics().stream().map(t -> t.name()).toList());
            var lookups = h.broker.requests(ApiKeys.FIND_COORDINATOR);
            assertEquals(2, lookups.size());
            assertEquals(6, lookups.get(0).version());
            var share = (FindCoordinatorRequestData) lookups.get(0).body();
            assertEquals(2, share.keyType(), "a share coordinator is asked for");
            var topicId = hex(h.broker.topicId());
            assertEquals(List.of(KEY.wireKey(topicId)), share.coordinatorKeys(), "the wire key carries the broker's own topic ID, never one the plan supplied");
            assertEquals(4, lookups.get(1).version());
            var group = (FindCoordinatorRequestData) lookups.get(1).body();
            assertEquals(0, group.keyType());
            assertEquals(List.of("share-g"), group.coordinatorKeys());
            var receipt = h.report(ShareCoordinatorReport.class).receipt("w", new ActionRef(lookup));
            assertEquals(topicId, receipt.topicId());
            assertEquals(new CoordinatorDiscoveryReport.Key(KEY.wireKey(topicId), 0, 1, "127.0.0.1:9099"), receipt.share());
            assertEquals(new CoordinatorDiscoveryReport.Key("share-g", 0, 0, h.broker.address()), receipt.group());
        }
    }

    @Test @SourceVerifies(ShareCoordinatorLookup.class)
    void aPeerThatNamesOneCoordinatorForBothKeysOrRefusesTheShareKeyOrDoesNotNameTheTopicLeavesNoReceipt() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w"))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC); // every key, whatever its type, lives on this one peer
            h.run(new Open("w"));
            assertThrows(IllegalArgumentException.class, () -> h.run(new ShareCoordinatorLookup("w", KEY, 5_000)), "one coordinator for both keys is not the split the lookup measures");
            h.broker.on(ApiKeys.FIND_COORDINATOR, received -> {
                var data = new FindCoordinatorResponseData();
                for (var key : ((FindCoordinatorRequestData) received.body()).coordinatorKeys())
                    data.coordinators().add(new FindCoordinatorResponseData.Coordinator().setKey(key).setErrorCode(Errors.COORDINATOR_NOT_AVAILABLE.code()).setNodeId(-1).setHost("").setPort(-1));
                return data;
            });
            assertThrows(IllegalArgumentException.class, () -> h.run(new ShareCoordinatorLookup("w", KEY, 5_000)), "a refused share lookup names no coordinator");
            int lookups = h.broker.requests(ApiKeys.FIND_COORDINATOR).size();
            assertThrows(IllegalStateException.class, () -> h.run(new ShareCoordinatorLookup("w", new ShareCoordinatorKey("share-g", "ghost", 0), 5_000)));
            assertEquals(lookups, h.broker.requests(ApiKeys.FIND_COORDINATOR).size(), "no coordinator was asked for a topic the broker does not name");
            h.run(new Close("w"));
            assertTrue(h.session.reports().stream().noneMatch(ShareCoordinatorReport.class::isInstance));
        }
    }
}
