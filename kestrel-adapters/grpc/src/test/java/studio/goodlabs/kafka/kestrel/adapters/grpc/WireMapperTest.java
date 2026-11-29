// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.WireMapper;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicAutoCreation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProtocolMode;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureStatus;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.FetchSession;
import studio.goodlabs.kafka.kestrel.domain.event.GroupMember;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/** What goes over the wire comes back unchanged, and nothing illegal is accepted as a default. */
class WireMapperTest {

    private static final Instant WHEN = Instant.parse("2026-01-02T03:04:05.123456789Z");

    @Test
    void aClusterSpecificationSurvivesTheTrip() {
        ClusterSpecification spec = new ClusterSpecification(
                3,
                List.of(new TopicSpec("a", 1), new TopicSpec("b", 12)),
                new KafkaTarget(new KafkaRelease(3, 7), Map.of("auto.create.topics.enable", "false")));

        assertThat(WireMapper.fromWire(WireMapper.toWire(spec))).isEqualTo(spec);
    }

    @Test
    void brokerEndpointsSurviveTheTrip() {
        ClusterSpecification spec = new ClusterSpecification(
                3, List.of(new TopicSpec("a", 1)), KafkaTarget.of(3, 7),
                BrokerEndpoints.advertising("0.0.0.0", "host.docker.internal").pinnedAt(19092));

        assertThat(WireMapper.fromWire(WireMapper.toWire(spec))).isEqualTo(spec);
    }

    @Test
    void aSpecificationWithoutEndpointsIsOnLoopbackNotSomethingElse() {
        ControlProto.ClusterSpec withoutEndpoints = WireMapper.toWire(
                new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 7))).toBuilder().clearEndpoints().build();

        assertThat(WireMapper.fromWire(withoutEndpoints).endpoints()).isEqualTo(BrokerEndpoints.LOOPBACK);
    }

    @Test
    void anEmptyAdvertisedHostMeansTheBindHostAndAnEmptyBindHostMeansLoopback() {
        ControlProto.ClusterSpec onlyBind = WireMapper.toWire(new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 7)))
                .toBuilder().setEndpoints(ControlProto.EndpointSpec.newBuilder().setBindHost("0.0.0.0")).build();
        ControlProto.ClusterSpec onlyPort = WireMapper.toWire(new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 7)))
                .toBuilder().setEndpoints(ControlProto.EndpointSpec.newBuilder().setBasePort(9092)).build();

        assertThat(WireMapper.fromWire(onlyBind).endpoints().advertisedHost()).isEqualTo("0.0.0.0");
        assertThat(WireMapper.fromWire(onlyPort).endpoints())
                .isEqualTo(BrokerEndpoints.LOOPBACK.pinnedAt(9092));
    }

    @Test
    void aResponsePatchWithEveryOperationSurvivesTheTripAtTheOnePhaseItHas() {
        RuleAction patch = new RuleAction.PatchResponse(java.util.List.of(
                new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.DropBroker(1),
                new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.RewriteBroker(0, "h", 9092),
                new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionLeader("t", 0, 7),
                new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionError("t", 0, KafkaErrorCode.of(5)),
                new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetThrottle(250)));
        FaultRule rule = new FaultRule(
                new RuleId("patch"),
                new RequestSelector(KafkaApiKey.of(3), Optional.empty(), Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_SEND,
                patch);

        assertThat(WireMapper.fromWire(WireMapper.toWire(rule))).isEqualTo(rule);
        for (RequestPhase other : new RequestPhase[] {RequestPhase.BEFORE_APPLY, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE}) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> new FaultRule(rule.id(), rule.selector(), other, patch))
                    .as("a response is patched only where one exists").isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void everyFrameCorruptionSurvivesTheTripAndIsTheOnlyPatchOfItsRule() {
        for (studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.Mode mode
                : studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.Mode.values()) {
            FaultRule rule = new FaultRule(
                    new RuleId("corrupt-" + mode.kind()),
                    new RequestSelector(KafkaApiKey.of(3), Optional.empty(), Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER)),
                    RequestPhase.BEFORE_SEND,
                    new RuleAction.PatchResponse(java.util.List.of(new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame(mode))));
            assertThat(WireMapper.fromWire(WireMapper.toWire(rule))).isEqualTo(rule);
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new RuleAction.PatchResponse(java.util.List.of(
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame(
                                studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.Mode.TRUNCATE),
                        new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetThrottle(1))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void everyRuleActionAndSelectorShapeSurvivesTheTrip() {
        List<RuleAction> actions = List.of(
                new RuleAction.ReturnError(KafkaErrorCode.of(7)),
                new RuleAction.ReturnError(KafkaErrorCode.of(-1)),
                new RuleAction.ReturnPartitionError(KafkaErrorCode.of(12)),
                new RuleAction.DisconnectConnection(),
                new RuleAction.ResetConnection(),
                new RuleAction.Observe(),
                new RuleAction.ApplyMutation(new ClusterMutation.MoveLeader(new TopicPartition("t", 2), new BrokerId(1))));
        List<RequestSelector> selectors = List.of(
                new RequestSelector(KnownKafkaIds.PRODUCE, Optional.empty(), Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER)),
                new RequestSelector(KafkaApiKey.of(1000), Optional.of("t"), Optional.empty(), new Occurrence(2, OccurrenceScope.BROKER)),
                RequestSelector.of(KnownKafkaIds.FETCH, "t", 0, new Occurrence(3, OccurrenceScope.TOPIC_PARTITION)),
                RequestSelector.ofGroup(KafkaApiKey.of(8), "g1", new Occurrence(2, OccurrenceScope.CLUSTER)),
                new RequestSelector(KafkaApiKey.of(8), Optional.of("t"), Optional.of(0), Optional.of("g1"),
                        new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)));
        int n = 0;
        for (RuleAction action : actions) {
            for (RequestSelector selector : selectors) {
                for (RequestPhase phase : RequestPhase.values()) {
                    FaultRule rule = new FaultRule(new RuleId("rule-" + n++), selector, phase, action);
                    assertThat(WireMapper.fromWire(WireMapper.toWire(rule))).isEqualTo(rule);
                }
            }
        }
    }

    @Test
    void holdRulesSurviveTheTripAtTheirOnePhase() {
        RequestSelector selector = RequestSelector.ofGroup(KafkaApiKey.of(8), "g1", new Occurrence(2, OccurrenceScope.CLUSTER));
        FaultRule hold = new FaultRule(new RuleId("hold"), selector, RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest());
        FaultRule withhold = new FaultRule(new RuleId("withhold"), selector, RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse());

        assertThat(WireMapper.fromWire(WireMapper.toWire(hold))).isEqualTo(hold);
        assertThat(WireMapper.fromWire(WireMapper.toWire(withhold))).isEqualTo(withhold);
    }

    @Test
    void timedReleaseBoundsAndTheirCauseSurviveTheTripAndZeroIsNotABound() {
        RequestSelector selector = RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.CLUSTER));
        FaultRule hold = new FaultRule(new RuleId("hold"), selector, RequestPhase.BEFORE_APPLY,
                RuleAction.HoldRequest.after(java.time.Duration.ofMillis(250)));
        FaultRule withhold = new FaultRule(new RuleId("withhold"), selector, RequestPhase.BEFORE_SEND,
                RuleAction.WithholdResponse.after(java.time.Duration.ofSeconds(3)));
        assertThat(WireMapper.fromWire(WireMapper.toWire(hold))).isEqualTo(hold);
        assertThat(WireMapper.fromWire(WireMapper.toWire(withhold))).isEqualTo(withhold);

        ControlProto.FaultRule zero = WireMapper.toWire(hold).toBuilder()
                .setAction(ControlProto.RuleAction.newBuilder().setHoldRequest(
                        ControlProto.RuleAction.HoldRequest.newBuilder().setReleaseAfterMillis(0)))
                .build();
        assertThatThrownBy(() -> WireMapper.fromWire(zero)).isInstanceOf(RuntimeException.class);

        ScenarioEvent expired = new ScenarioEvent.RequestHoldResolved(
                new EventId("e5"), 5, WHEN, new HoldId("hold-1"), new RuleId("hold"), new RequestId("req-1"),
                new ConnectionId("conn-7"), HoldState.RELEASED, HoldCause.BOUND_EXPIRED, Optional.of(new EventId("e3")));
        assertThat(WireMapper.fromWire(WireMapper.toWire(expired))).isEqualTo(expired);
    }

    @Test
    void aHoldOnTheWireAtAnotherPhaseIsAProtocolViolationNotMovedToAnotherPhase() {
        ControlProto.FaultRule wire = WireMapper.toWire(new FaultRule(
                        new RuleId("hold"),
                        RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                        RequestPhase.BEFORE_APPLY,
                        new RuleAction.HoldRequest()))
                .toBuilder()
                .setPhase(ControlProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE)
                .build();

        assertThatThrownBy(() -> WireMapper.fromWire(wire)).isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void theHoldEventsSurviveTheTrip() {
        RequestId request = new RequestId("req-1");
        EventId applied = new EventId("e3");
        EventId withheld = new EventId("e4");
        List<ScenarioEvent> events = List.of(
                new ScenarioEvent.RequestHoldResolved(
                        new EventId("e5"), 5, WHEN, new HoldId("hold-1"), new RuleId("hold"), request,
                        new ConnectionId("conn-7"), HoldState.DISCARDED, HoldCause.CONNECTION_LOST, Optional.of(applied)),
                new ScenarioEvent.RequestHoldResolved(
                        new EventId("e5b"), 6, WHEN, new HoldId("hold-1"), new RuleId("hold"), request,
                        new ConnectionId("conn-7"), HoldState.RELEASED, HoldCause.RELEASE_REQUESTED, Optional.of(applied)),
                new ScenarioEvent.ResponseWithheld(
                        new EventId("e4"), 4, WHEN, new HoldId("hold-2"), new RuleId("withhold"), request, Optional.of(applied)),
                new ScenarioEvent.ResponseReleased(
                        new EventId("e6"), 7, WHEN, new HoldId("hold-2"), request, HoldState.DISCARDED,
                        HoldCause.SESSION_CLOSED, Optional.of(withheld)));

        for (ScenarioEvent event : events) {
            assertThat(WireMapper.fromWire(WireMapper.toWire(event))).as("%s", event).isEqualTo(event);
        }
    }

    @Test
    void theArmingOfARuleBoundEventSurvivesTheTripAndAbsentStaysAbsent() {
        EventId applied = new EventId("e3");
        RequestId request = new RequestId("req-1");
        List<ScenarioEvent> events = List.of(
                new ScenarioEvent.RuleArmed(new EventId("e1"), 1, WHEN, new RuleId("r"), Optional.empty(), java.util.OptionalLong.of(2)),
                new ScenarioEvent.RuleArmed(new EventId("e1"), 1, WHEN, new RuleId("r"), Optional.empty()),
                new ScenarioEvent.RuleMatched(new EventId("e2"), 2, WHEN, new RuleId("r"), request, "cluster",
                        Optional.of(new EventId("e0")), java.util.OptionalLong.of(2)),
                new ScenarioEvent.FaultApplied(applied, 3, WHEN, new RuleId("r"), request,
                        studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY, "hold-request",
                        Optional.of(new EventId("e2")), java.util.OptionalLong.of(2)),
                new ScenarioEvent.RequestHoldResolved(new EventId("e5"), 5, WHEN, new HoldId("hold-1"), new RuleId("r"), request,
                        new ConnectionId("conn-7"), HoldState.DISCARDED, HoldCause.CONNECTION_LOST, Optional.of(applied),
                        java.util.OptionalLong.of(2)),
                new ScenarioEvent.ResponseWithheld(new EventId("e4"), 4, WHEN, new HoldId("hold-2"), new RuleId("r"), request,
                        Optional.of(applied), java.util.OptionalLong.of(3)));

        for (ScenarioEvent event : events) {
            assertThat(WireMapper.fromWire(WireMapper.toWire(event))).as("%s", event).isEqualTo(event);
        }
    }

    @Test
    void aHoldEventWithAnUnspecifiedStateOrCauseOrNoConnectionIsAProtocolViolation() {
        ControlProto.ScenarioEvent good = WireMapper.toWire(new ScenarioEvent.RequestHoldResolved(
                new EventId("e5"), 5, WHEN, new HoldId("hold-1"), new RuleId("hold"), new RequestId("req-1"),
                new ConnectionId("conn-7"), HoldState.DISCARDED, HoldCause.CONNECTION_LOST, Optional.of(new EventId("e3"))));
        ControlProto.ScenarioEvent.RequestHoldResolved body = good.getRequestHoldResolved();

        for (ControlProto.ScenarioEvent bad : List.of(
                good.toBuilder().setRequestHoldResolved(body.toBuilder().clearState()).build(),
                good.toBuilder().setRequestHoldResolved(body.toBuilder().clearCause()).build(),
                good.toBuilder().setRequestHoldResolved(body.toBuilder().clearConnectionId()).build(),
                good.toBuilder().setRequestHoldResolved(body.toBuilder().setHoldId("")).build(),
                // a release is requested: this combination is no resolution
                good.toBuilder().setRequestHoldResolved(body.toBuilder()
                        .setState(ControlProto.HoldState.HOLD_STATE_RELEASED)).build())) {
            assertThatThrownBy(() -> WireMapper.fromWire(bad)).isInstanceOf(BackendError.TransportFailure.class);
        }
    }

    @Test
    void aHoldOutcomeSurvivesTheTripAndAnUnspecifiedOneIsAProtocolViolation() {
        HoldOutcome outcome = new HoldOutcome(
                new HoldId("hold-1"), new RequestId("req-1"), HoldState.DISCARDED, HoldCause.CONNECTION_LOST);

        assertThat(WireMapper.fromWire(WireMapper.toWire(outcome))).isEqualTo(outcome);
        assertThatThrownBy(() -> WireMapper.fromWire(WireMapper.toWire(outcome).toBuilder().clearState().build()))
                .isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(WireMapper.toWire(outcome).toBuilder().clearCause().build()))
                .isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void aRetentionAcrossThePeersCloseItsDeliveryAndItsExpirySurviveTheTripAndAContradictoryDeliveryIsAProtocolViolation() {
        RequestSelector selector = RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.CLUSTER));
        FaultRule retaining = new FaultRule(new RuleId("retain"), selector, RequestPhase.BEFORE_SEND,
                RuleAction.WithholdResponse.retainingOnPeerClose(java.time.Duration.ofSeconds(5)));
        assertThat(WireMapper.fromWire(WireMapper.toWire(retaining))).isEqualTo(retaining);
        assertThat(WireMapper.toWire(retaining).getAction().getWithholdResponse().hasRetainOnPeerCloseMillis()).isTrue();
        assertThat(WireMapper.toWire(new FaultRule(new RuleId("plain"), selector, RequestPhase.BEFORE_SEND,
                        new RuleAction.WithholdResponse())).getAction().getWithholdResponse().hasRetainOnPeerCloseMillis())
                .as("not set is the default policy").isFalse();

        RequestId request = new RequestId("req-1");
        for (ResponseDelivery delivery : List.of(
                new ResponseDelivery(ResponseDelivery.Outcome.WRITTEN, Optional.empty(), ResponseDelivery.Attempt.ACCEPTED, Optional.empty()),
                new ResponseDelivery(ResponseDelivery.Outcome.WRITE_FAILED, Optional.empty(), ResponseDelivery.Attempt.FAILED, Optional.of("closed")),
                new ResponseDelivery(ResponseDelivery.Outcome.PEER_CLOSED, Optional.of(ResponseDelivery.PeerClose.FIN),
                        ResponseDelivery.Attempt.ACCEPTED, Optional.empty()),
                new ResponseDelivery(ResponseDelivery.Outcome.PEER_CLOSED, Optional.of(ResponseDelivery.PeerClose.RST),
                        ResponseDelivery.Attempt.NOT_ATTEMPTED, Optional.empty()),
                new ResponseDelivery(ResponseDelivery.Outcome.PEER_CLOSED, Optional.of(ResponseDelivery.PeerClose.READ_ERROR),
                        ResponseDelivery.Attempt.FAILED, Optional.of("reset")))) {
            ScenarioEvent released = new ScenarioEvent.ResponseReleased(new EventId("e6"), 7, WHEN, new HoldId("hold-2"), request,
                    HoldState.RELEASED, HoldCause.RELEASE_REQUESTED, Optional.of(new EventId("e4")), Optional.of(delivery));
            assertThat(WireMapper.fromWire(WireMapper.toWire(released))).as("%s", delivery).isEqualTo(released);
            HoldOutcome outcome = new HoldOutcome(new HoldId("hold-2"), request, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED, Optional.of(delivery));
            assertThat(WireMapper.fromWire(WireMapper.toWire(outcome))).as("%s", delivery).isEqualTo(outcome);
        }
        ScenarioEvent expired = new ScenarioEvent.ResponseReleased(new EventId("e6"), 7, WHEN, new HoldId("hold-2"), request,
                HoldState.DISCARDED, HoldCause.RETENTION_EXPIRED, Optional.of(new EventId("e4")));
        assertThat(WireMapper.fromWire(WireMapper.toWire(expired))).isEqualTo(expired);
        assertThat(WireMapper.toWire(expired).getResponseReleased().hasDelivery()).as("nothing written, nothing claimed").isFalse();

        ControlProto.ScenarioEvent good = WireMapper.toWire(new ScenarioEvent.ResponseReleased(new EventId("e6"), 7, WHEN, new HoldId("hold-2"),
                request, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED, Optional.of(new EventId("e4")),
                Optional.of(new ResponseDelivery(ResponseDelivery.Outcome.WRITTEN, Optional.empty(), ResponseDelivery.Attempt.ACCEPTED, Optional.empty()))));
        ControlProto.ResponseDelivery delivery = good.getResponseReleased().getDelivery();
        for (ControlProto.ResponseDelivery bad : List.of(
                delivery.toBuilder().clearOutcome().build(),
                delivery.toBuilder().clearAttempt().build(),
                delivery.toBuilder().setPeerClose(ControlProto.PeerCloseKind.PEER_CLOSE_KIND_FIN).build(),
                delivery.toBuilder().setOutcomeValue(77).build(),
                delivery.toBuilder().setOutcome(ControlProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED).build())) {
            assertThatThrownBy(() -> WireMapper.fromWire(good.toBuilder()
                            .setResponseReleased(good.getResponseReleased().toBuilder().setDelivery(bad)).build()))
                    .as("%s", bad).isInstanceOf(BackendError.TransportFailure.class);
        }
    }

    @Test
    void anUnknownApiKeyAndErrorCodeStayRepresentable() {
        FaultRule rule = new FaultRule(
                new RuleId("x"),
                new RequestSelector(KafkaApiKey.of(32000), Optional.empty(), Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_SEND,
                new RuleAction.ReturnError(KafkaErrorCode.of(31999)));

        assertThat(WireMapper.fromWire(WireMapper.toWire(rule))).isEqualTo(rule);
    }

    @Test
    void everyEventTypeSurvivesTheTripWithEveryOptionalField() {
        EventId cause = new EventId("cause");
        RequestId request = new RequestId("req");
        List<ScenarioEvent> events = List.of(
                new ScenarioEvent.RuleArmed(new EventId("e1"), 1, WHEN, new RuleId("r"), Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2"), 2, WHEN, request, KnownKafkaIds.PRODUCE, (short) 9, 2,
                        List.of(new PartitionReference(new TopicReference.Resolved("t"), 0),
                                new PartitionReference(new TopicReference.Unresolved("uuid-1"), 3)),
                        true, Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2b"), 3, WHEN, request, KafkaApiKey.of(1000), (short) -1, 0, List.of(), false, Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2c"), 3, WHEN, request, KnownKafkaIds.PRODUCE, (short) 9, 0,
                        List.of(new PartitionReference(new TopicReference.Resolved("t"), 0)), false,
                        Optional.of(new ProducerIdentity(
                                Long.MAX_VALUE, Short.MIN_VALUE, Optional.of("txn"),
                                List.of(new ProducerIdentity.ProducedBatch(
                                                new PartitionReference(new TopicReference.Resolved("t"), 0), Integer.MIN_VALUE),
                                        new ProducerIdentity.ProducedBatch(
                                                new PartitionReference(new TopicReference.Unresolved("uuid-1"), 4), 7)),
                                true)),
                        Optional.of(new FetchSession(Integer.MIN_VALUE, -1, 3)),
                        Optional.of(new GroupMember("g", Optional.of(""), Optional.empty(), java.util.OptionalInt.of(-1))),
                        Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2e"), 3, WHEN, request, KafkaApiKey.of(68), (short) 0, 0, List.of(), false,
                        Optional.empty(), Optional.empty(),
                        Optional.of(new GroupMember("g", Optional.of("m"), Optional.of("static-1"),
                                java.util.OptionalInt.empty(), java.util.OptionalInt.of(-2))),
                        Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2ga"), 3, WHEN, request, KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                        Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false,
                        Optional.empty(), java.util.OptionalInt.of(-1), Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2gb"), 3, WHEN, request, KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                        Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false,
                        Optional.empty(), java.util.OptionalInt.of(0), Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2gc"), 3, WHEN, request, KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                        Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false,
                        Optional.empty(), java.util.OptionalInt.of(1), Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2d"), 3, WHEN, request, KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                        Optional.of(new ProducerIdentity(-1, (short) -1, Optional.empty(), List.of(), false)),
                        Optional.empty(), Optional.empty(), Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2f"), 3, WHEN, request, KafkaApiKey.of(8), (short) 9, 0, List.of(), false,
                        Optional.empty(), Optional.empty(),
                        Optional.of(new GroupMember("g", Optional.of("m"), Optional.empty(),
                                java.util.OptionalInt.empty(), java.util.OptionalInt.empty(), java.util.OptionalInt.of(-1))),
                        Optional.empty()),
                new ScenarioEvent.ResponseWritten(
                        new EventId("e5c"), 6, WHEN, request, Optional.empty(),
                        Optional.of(new ResponseErrors(Optional.empty(), List.of(
                                new ResponseErrors.EntityError(new ResponseErrors.Entity.Group("g1"), KafkaErrorCode.of(0)),
                                new ResponseErrors.EntityError(
                                        new ResponseErrors.Entity.Partition(new PartitionReference(new TopicReference.Resolved("t"), 0)),
                                        KafkaErrorCode.of(3), Optional.of("g1")),
                                new ResponseErrors.EntityError(
                                        new ResponseErrors.Entity.Partition(new PartitionReference(new TopicReference.Resolved("t"), 0)),
                                        KafkaErrorCode.of(0))), false)),
                        Optional.of(cause)),
                new ScenarioEvent.ResponseWritten(
                        new EventId("e5e"), 6, WHEN, request, Optional.empty(),
                        Optional.of(new ResponseErrors(Optional.empty(), List.of(
                                new ResponseErrors.EntityError(new ResponseErrors.Entity.ConfigResource(2, "t"), KafkaErrorCode.of(0)),
                                new ResponseErrors.EntityError(new ResponseErrors.Entity.ConfigResource(4, "t"), KafkaErrorCode.of(3))), false)),
                        Optional.of(cause)),
                new ScenarioEvent.ResponseWritten(
                        new EventId("e5f"), 6, WHEN, request, Optional.empty(),
                        Optional.of(new ResponseErrors(Optional.of(KafkaErrorCode.of(33)), List.of(), false)),
                        Optional.of(cause)),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2g"), 3, WHEN, request, KafkaApiKey.of(18), (short) 3, 0, List.of(), false,
                        Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), true,
                        Optional.empty()),
                new ScenarioEvent.RuleMatched(new EventId("e3"), 4, WHEN, new RuleId("r"), request, "scope", Optional.of(cause)),
                new ScenarioEvent.FaultApplied(
                        new EventId("e4"), 5, WHEN, new RuleId("r"), request, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, "ReturnError", Optional.of(cause)),
                new ScenarioEvent.ResponseWritten(new EventId("e5"), 6, WHEN, request, Optional.of(KafkaErrorCode.of(7)), Optional.of(cause)),
                new ScenarioEvent.ResponseWritten(new EventId("e5b"), 7, WHEN, request, Optional.empty(), Optional.of(cause)),
                new ScenarioEvent.ConnectionClosed(new EventId("e6"), 8, WHEN, ConnectionCloseReason.FAULT, Optional.of(request), Optional.of(cause)),
                new ScenarioEvent.ConnectionClosed(new EventId("e6b"), 9, WHEN, ConnectionCloseReason.PEER, Optional.empty(), Optional.empty()),
                new ScenarioEvent.ConnectionClosed(new EventId("e6c"), 10, WHEN, ConnectionCloseReason.SHUTDOWN, Optional.empty(), Optional.empty()),
                new ScenarioEvent.ConnectionClosed(new EventId("e6d"), 11, WHEN, ConnectionCloseReason.BROKER_REMOVED, Optional.empty(), Optional.empty()),
                new ScenarioEvent.RequestObserved(
                        new EventId("e2h"), 3, WHEN, request, KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                        Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false,
                        Optional.of(new ConnectionId("conn-7")), Optional.empty()),
                new ScenarioEvent.ResponseWritten(
                        new EventId("e5d"), 6, WHEN, request, Optional.empty(), Optional.empty(),
                        java.util.OptionalInt.empty(), Optional.of(new ConnectionId("conn-7")), Optional.of(cause)),
                new ScenarioEvent.ConnectionClosed(
                        new EventId("e6e"), 12, WHEN, ConnectionCloseReason.PEER, Optional.empty(),
                        Optional.of(new ConnectionId("conn-7")), Optional.empty()));

        for (ScenarioEvent event : events) {
            assertThat(WireMapper.fromWire(WireMapper.toWire(event))).as("%s", event).isEqualTo(event);
        }
    }

    @Test
    void anAbsentConnectionStaysAbsentOnTheWireAndIsNeverReadAsADefault() {
        ScenarioEvent without = new ScenarioEvent.RequestObserved(
                new EventId("e"), 1, WHEN, new RequestId("req"), KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                Optional.empty());
        ScenarioEvent closed = new ScenarioEvent.ConnectionClosed(
                new EventId("c"), 2, WHEN, ConnectionCloseReason.PEER, Optional.empty(), Optional.empty());

        assertThat(WireMapper.toWire(without).getRequestObserved().hasConnectionId()).isFalse();
        assertThat(WireMapper.toWire(closed).getConnectionClosed().hasConnectionId()).isFalse();
        assertThat(((ScenarioEvent.RequestObserved) WireMapper.fromWire(WireMapper.toWire(without))).connection()).isEmpty();
    }

    @Test
    void requestDetailsRoundTripAndAnAbsentMemberStaysAbsent() {
        var d = studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.ofCoordinatorKeys(
                        new studio.goodlabs.kafka.kestrel.domain.event.CoordinatorKeys(OptionalInt.empty(), List.of("b", "a"), true))
                .withGroups(new studio.goodlabs.kafka.kestrel.domain.event.RequestGroups(List.of("g"), false))
                .withTopics(new studio.goodlabs.kafka.kestrel.domain.event.RequestTopics(false, List.of(
                        studio.goodlabs.kafka.kestrel.domain.event.RequestTopics.Target.of("t", 0),
                        new studio.goodlabs.kafka.kestrel.domain.event.RequestTopics.Target(
                                new TopicReference.Unresolved("ab"), OptionalInt.empty())), false));
        var full = new studio.goodlabs.kafka.kestrel.domain.event.RequestDetails(
                d.coordinatorKeys(), d.groups(), d.topics(),
                Optional.of(new studio.goodlabs.kafka.kestrel.domain.event.ProduceCompression(List.of(
                        new studio.goodlabs.kafka.kestrel.domain.event.ProduceCompression.BatchCodec(
                                new PartitionReference(new TopicReference.Resolved("t"), 1), 1)), false)),
                Optional.of(false));
        ScenarioEvent event = new ScenarioEvent.RequestObserved(
                new EventId("e"), 1, WHEN, new RequestId("req"), KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), false, Optional.empty(),
                OptionalInt.of(0), full, Optional.empty());
        assertThat(WireMapper.fromWire(WireMapper.toWire(event))).isEqualTo(event);
        ControlProto.RequestDetails wire = WireMapper.toWire(event).getRequestObserved().getDetails();
        assertThat(wire.getCoordinatorKeys().hasKeyType()).isFalse();

        ScenarioEvent none = new ScenarioEvent.RequestObserved(
                new EventId("e"), 1, WHEN, new RequestId("req"), KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                Optional.empty());
        assertThat(WireMapper.toWire(none).getRequestObserved().hasDetails()).isFalse();
        assertThat(((ScenarioEvent.RequestObserved) WireMapper.fromWire(WireMapper.toWire(none))).details().isEmpty()).isTrue();
    }

    @Test
    void aBlankConnectionIdOnTheWireIsAProtocolViolationNotAnAbsentOne() {
        ControlProto.ScenarioEvent.Builder base = WireMapper.toWire(new ScenarioEvent.ConnectionClosed(
                        new EventId("c"), 2, WHEN, ConnectionCloseReason.PEER, Optional.empty(), Optional.empty()))
                .toBuilder();
        base.getConnectionClosedBuilder().setConnectionId("");

        assertThatThrownBy(() -> WireMapper.fromWire(base.build())).isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void aRequestMarkedUnattributedThatNamesAConnectionIsAProtocolViolation() {
        ControlProto.ScenarioEvent.Builder base = WireMapper.toWire(new ScenarioEvent.RequestObserved(
                        new EventId("e"), 1, WHEN, new RequestId("req"), KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                        Optional.empty()))
                .toBuilder();
        base.getRequestObservedBuilder().setResponseAttributionUnknown(true).setConnectionId("conn-1");

        assertThatThrownBy(() -> WireMapper.fromWire(base.build())).isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void anAbsentProducerIdentityStaysAbsentAndIsNeverReadAsAZeroIdentity() {
        ScenarioEvent without = new ScenarioEvent.RequestObserved(
                new EventId("e"), 1, WHEN, new RequestId("req"), KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                Optional.empty());

        ControlProto.ScenarioEvent wire = WireMapper.toWire(without);

        assertThat(wire.getRequestObserved().hasProducer()).isFalse();
        assertThat(((ScenarioEvent.RequestObserved) WireMapper.fromWire(wire)).producer()).isEmpty();
    }

    @Test
    void aProducerIdentityThatIsOutOfRangeOrIncompleteIsAProtocolViolationNotADefault() {
        ControlProto.ScenarioEvent.Builder base = WireMapper.toWire(new ScenarioEvent.RequestObserved(
                        new EventId("e"), 1, WHEN, new RequestId("req"), KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                        Optional.empty()))
                .toBuilder();

        ControlProto.ScenarioEvent hugeEpoch = withProducer(base, ControlProto.ProducerIdentity.newBuilder().setProducerEpoch(70_000).build());
        ControlProto.ScenarioEvent batchWithoutPartition = withProducer(base, ControlProto.ProducerIdentity.newBuilder()
                .addBatches(ControlProto.ProducerIdentity.ProducedBatch.newBuilder().setBaseSequence(1))
                .build());

        assertThatThrownBy(() -> WireMapper.fromWire(hugeEpoch)).isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(batchWithoutPartition)).isInstanceOf(BackendError.TransportFailure.class);
    }

    private static ControlProto.ScenarioEvent withProducer(
            ControlProto.ScenarioEvent.Builder base, ControlProto.ProducerIdentity producer) {
        ControlProto.ScenarioEvent.Builder copy = base.clone();
        copy.getRequestObservedBuilder().setProducer(producer);
        return copy.build();
    }

    @Test
    void aCompatibilityProfileSurvivesTheTripIncludingWhatItDoesNotKnow() {
        CompatibilityProfile profile = new CompatibilityProfile(
                new KafkaRelease(3, 7),
                Map.of(KnownKafkaIds.PRODUCE, ApiVersionRange.of(0, 11), KafkaApiKey.of(1000), ApiVersionRange.of(2, 2)),
                Map.of(
                        new FeatureId("kip-848"), FeatureStatus.absent("3.7 has no consumer protocol"),
                        new FeatureId("group.version"), FeatureStatus.enabledAtLevel(1, "finalized"),
                        new FeatureId("x"), FeatureStatus.unknown("not stated")));
        ClusterCompatibility compatibility = new ClusterCompatibility(Map.of(new BrokerId(0), profile, new BrokerId(5), profile));

        assertThat(WireMapper.fromWire(WireMapper.toWire(compatibility))).isEqualTo(compatibility);
    }

    @Test
    void brokerRequirementsSurviveTheTripAndClientRequirementsAreNeverSent() {
        List<CompatibilityRequirement> requirements = List.of(
                new CompatibilityRequirement.ApiVersions(KnownKafkaIds.PRODUCE, ApiVersionRange.of(3, 9)),
                CompatibilityRequirement.Feature.enabled(new FeatureId("a")),
                CompatibilityRequirement.Feature.enabledAtLevel(new FeatureId("b"), 2),
                CompatibilityRequirement.Feature.disabled(new FeatureId("c")),
                CompatibilityRequirement.Feature.absent(new FeatureId("d")));
        for (CompatibilityRequirement requirement : requirements) {
            assertThat(WireMapper.fromWire(WireMapper.toWire(requirement))).isEqualTo(requirement);
        }

        assertThatThrownBy(() -> WireMapper.toWire(new CompatibilityRequirement.ClientMode(new ClientProtocolMode("classic"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("broker-side");
    }

    @Test
    void everyTopicMutationSurvivesTheTrip() {
        List<ClusterMutation> mutations = List.of(
                new ClusterMutation.CreateTopic(new TopicSpec("a", 3)),
                new ClusterMutation.CreateTopic(new TopicSpec("b", 1, Map.of("retention.ms", "5", "cleanup.policy", "compact"))),
                new ClusterMutation.DeleteTopic("a"),
                new ClusterMutation.ExpandPartitions("b", 6),
                ClusterMutation.AddBroker.next(),
                ClusterMutation.AddBroker.withId(0),
                new ClusterMutation.RemoveBroker(new BrokerId(2)),
                new ClusterMutation.AdvanceLogStart(new TopicPartition("t", 3), 7),
                new ClusterMutation.RehashCoordinators(),
                new ClusterMutation.SetBrokerAvailability(
                        new BrokerId(1), studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.CRASHED),
                new ClusterMutation.SetFollowers(
                        new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("orders", 0), java.util.List.of(new BrokerId(1), new BrokerId(2))),
                new ClusterMutation.SetFollowers(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("orders", 0), java.util.List.of()),
                new ClusterMutation.CompactLogs(),
                new ClusterMutation.SetAdvertisedHost(new BrokerId(1), Optional.of("rotated.example")),
                new ClusterMutation.SetAdvertisedHost(new BrokerId(1), Optional.empty()),
                new ClusterMutation.SetApiVersionCeiling(
                        java.util.Optional.of(new BrokerId(0)),
                        studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(0),
                        java.util.OptionalInt.of(5)),
                new ClusterMutation.SetApiVersionCeiling(
                        java.util.Optional.empty(),
                        studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(3),
                        java.util.OptionalInt.empty()));

        for (ClusterMutation mutation : mutations) {
            assertThat(WireMapper.fromWire(WireMapper.toWire(mutation))).isEqualTo(mutation);
        }
    }

    @Test
    void topicConfigurationAndAutoCreationSurviveTheTripAndAbsenceMeansOff() {
        ClusterSpecification spec = new ClusterSpecification(1, List.of(new TopicSpec("a", 2, Map.of("retention.ms", "9"))), KafkaTarget.of(3, 7))
                .withAutoCreation(TopicAutoCreation.enabled(5));

        assertThat(WireMapper.fromWire(WireMapper.toWire(spec))).isEqualTo(spec);

        ControlProto.ClusterSpec withoutIt = WireMapper.toWire(spec).toBuilder().clearTopicAutoCreation().build();
        assertThat(WireMapper.fromWire(withoutIt).autoCreation()).isEqualTo(TopicAutoCreation.DISABLED);
    }

    @Test
    void tlsSettingsSurviveTheTripAndAbsenceMeansPlaintext() {
        studio.goodlabs.kafka.kestrel.domain.cluster.TlsSettings tls = new studio.goodlabs.kafka.kestrel.domain.cluster.TlsSettings(
                "-----BEGIN CERTIFICATE-----\nQUJD\n-----END CERTIFICATE-----\n", "-----BEGIN PRIVATE KEY-----\nS0VZ\n-----END PRIVATE KEY-----\n");
        ClusterSpecification spec = new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 7))
                .withSecurity(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity.withTls(tls));

        assertThat(WireMapper.fromWire(WireMapper.toWire(spec))).isEqualTo(spec);
        assertThat(WireMapper.fromWire(WireMapper.toWire(spec).toBuilder().clearSecurity().build()).security().isNone()).isTrue();
    }

    @Test
    void saslUsersAndEntriesSurviveTheTripAndAnUnspecifiedMechanismIsAProtocolViolation() {
        studio.goodlabs.kafka.kestrel.domain.cluster.SaslUser user = new studio.goodlabs.kafka.kestrel.domain.cluster.SaslUser(
                        studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism.SCRAM_SHA_512, "alice", "pw")
                .withAcls(
                        studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry.allow(
                                studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry.Resource.TOPIC,
                                "t",
                                studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry.Operation.WRITE),
                        new studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry(
                                studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry.Resource.GROUP,
                                "g-",
                                studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry.Pattern.PREFIXED,
                                studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry.Operation.READ,
                                false));
        ClusterSpecification spec = new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 7))
                .withSecurity(studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity.withSasl(
                        studio.goodlabs.kafka.kestrel.domain.cluster.SaslSettings.withAuthorisation(user)));

        assertThat(WireMapper.fromWire(WireMapper.toWire(spec))).isEqualTo(spec);

        ControlProto.ClusterSpec unspecified = WireMapper.toWire(spec).toBuilder()
                .setSecurity(ControlProto.SecuritySpec.newBuilder().setSasl(ControlProto.SaslSpec.newBuilder()
                        .addUsers(ControlProto.SaslUser.newBuilder().setName("a").setPassword("p"))))
                .build();
        assertThatThrownBy(() -> WireMapper.fromWire(unspecified)).isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void aLogStartAdvanceWithoutAPartitionIsAProtocolViolationNotADefault() {
        ControlProto.ClusterMutation wire = ControlProto.ClusterMutation.newBuilder()
                .setAdvanceLogStart(ControlProto.ClusterMutation.AdvanceLogStart.newBuilder().setOffset(3))
                .build();

        assertThatThrownBy(() -> WireMapper.fromWire(wire))
                .isInstanceOf(BackendError.TransportFailure.class)
                .hasMessageContaining("protocol violation");
    }

    @Test
    void aNegativeLogStartOffsetIsAProtocolViolationNotAnOffsetOfZero() {
        ControlProto.ClusterMutation wire = ControlProto.ClusterMutation.newBuilder()
                .setAdvanceLogStart(ControlProto.ClusterMutation.AdvanceLogStart.newBuilder()
                        .setPartition(ControlProto.TopicPartition.newBuilder().setTopic("t").setPartition(0))
                        .setOffset(-1))
                .build();

        assertThatThrownBy(() -> WireMapper.fromWire(wire))
                .isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void aMutationSurvivesTheTrip() {
        ClusterMutation mutation = new ClusterMutation.MoveLeader(new TopicPartition("t", 4), new BrokerId(2));

        assertThat(WireMapper.fromWire(WireMapper.toWire(mutation))).isEqualTo(mutation);
    }

    // --- nothing illegal is defaulted ---

    @Test
    void anUnsetOneofIsAProtocolViolationNotADefault() {
        assertThatThrownBy(() -> WireMapper.fromWire(ControlProto.ClusterMutation.getDefaultInstance()))
                .isInstanceOf(BackendError.TransportFailure.class)
                .hasMessageContaining("protocol violation");
        assertThatThrownBy(() -> WireMapper.fromWire(ControlProto.BrokerRequirement.getDefaultInstance()))
                .isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(ControlProto.ScenarioEvent.newBuilder()
                        .setEventId("e").setSequence(1).setTimestamp(com.google.protobuf.Timestamp.getDefaultInstance()).build()))
                .isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void anUnspecifiedOrUnknownEnumIsAProtocolViolation() {
        ControlProto.FaultRule valid = WireMapper.toWire(new FaultRule(
                new RuleId("r"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.Observe()));

        assertThatThrownBy(() -> WireMapper.fromWire(valid.toBuilder().setPhase(ControlProto.RequestPhase.REQUEST_PHASE_UNSPECIFIED).build()))
                .isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(valid.toBuilder().setPhaseValue(99).build()))
                .isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(valid.toBuilder()
                        .setSelector(valid.getSelector().toBuilder().setOccurrenceScope(ControlProto.OccurrenceScope.OCCURRENCE_SCOPE_UNSPECIFIED))
                        .build()))
                .isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void aValueTheDomainRefusesIsAProtocolViolation() {
        // occurrence_nth 0 is not a 1-based occurrence; a negative broker count is not a cluster.
        ControlProto.FaultRule rule = WireMapper.toWire(new FaultRule(
                new RuleId("r"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.Observe()));
        assertThatThrownBy(() -> WireMapper.fromWire(rule.toBuilder()
                        .setSelector(rule.getSelector().toBuilder().setOccurrenceNth(0))
                        .build()))
                .isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(ControlProto.ClusterSpec.getDefaultInstance()))
                .isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(ControlProto.ClusterCompatibility.getDefaultInstance()))
                .isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void anAbsentMessageTheDomainNeedsIsNotReadAsItsZeroValue() {
        ControlProto.ClusterSpec spec = WireMapper.toWire(new ClusterSpecification(
                1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)));
        assertThatThrownBy(() -> WireMapper.fromWire(spec.toBuilder().clearKafkaRelease().build()))
                .isInstanceOf(BackendError.TransportFailure.class);

        ControlProto.BrokerRequirement requirement = WireMapper.toWire(
                new CompatibilityRequirement.ApiVersions(KnownKafkaIds.PRODUCE, ApiVersionRange.of(3, 9)));
        assertThatThrownBy(() -> WireMapper.fromWire(requirement.toBuilder()
                        .setApiVersions(requirement.getApiVersions().toBuilder().clearAccepted())
                        .build()))
                .isInstanceOf(BackendError.TransportFailure.class);

        ControlProto.CompatibilityProfile profile = ControlProto.CompatibilityProfile.newBuilder()
                .setRelease(ControlProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7))
                .addApis(ControlProto.CompatibilityProfile.Api.newBuilder().setApiKey(0))
                .build();
        assertThatThrownBy(() -> WireMapper.fromWire(ControlProto.ClusterCompatibility.newBuilder()
                        .addBrokers(ControlProto.ClusterCompatibility.Broker.newBuilder().setBrokerId(0).setProfile(profile))
                        .build()))
                .isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(ControlProto.ClusterCompatibility.newBuilder()
                        .addBrokers(ControlProto.ClusterCompatibility.Broker.newBuilder().setBrokerId(0))
                        .build()))
                .isInstanceOf(BackendError.TransportFailure.class);

        ControlProto.FaultRule rule = WireMapper.toWire(new FaultRule(
                new RuleId("r"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.Observe()));
        assertThatThrownBy(() -> WireMapper.fromWire(rule.toBuilder().clearSelector().build()))
                .isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(rule.toBuilder().clearAction().build()))
                .isInstanceOf(BackendError.TransportFailure.class);
    }

    @Test
    void aBrokerOrApiReportedTwiceIsAProtocolViolation() {
        ControlProto.ClusterCompatibility.Broker broker = ControlProto.ClusterCompatibility.Broker.newBuilder()
                .setBrokerId(0)
                .setProfile(ControlProto.CompatibilityProfile.newBuilder()
                        .setRelease(ControlProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7)))
                .build();

        assertThatThrownBy(() -> WireMapper.fromWire(
                        ControlProto.ClusterCompatibility.newBuilder().addBrokers(broker).addBrokers(broker).build()))
                .isInstanceOf(BackendError.TransportFailure.class)
                .hasMessageContaining("twice");
    }

    @Test
    void featureLevelPresenceIsPreserved() {
        FeatureStatus withoutLevel = FeatureStatus.enabled("on");
        assertThat(withoutLevel.level()).isEqualTo(OptionalInt.empty());
        CompatibilityProfile profile = new CompatibilityProfile(
                new KafkaRelease(4, 0), Map.of(), Map.of(new FeatureId("f"), withoutLevel));

        CompatibilityProfile back = WireMapper.fromWire(WireMapper.toWire(new ClusterCompatibility(Map.of(new BrokerId(0), profile))))
                .brokers().get(new BrokerId(0));

        assertThat(back.feature(new FeatureId("f")).level()).isEmpty();
    }
}
