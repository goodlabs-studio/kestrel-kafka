// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.ControlProtocol;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.WireMapper;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.KestrelControlGrpc;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.contract.ObservingBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Protocol version 2 carries state witnesses (ADR-0010, #62). What goes over the wire comes back unchanged,
 * absent stays absent, nothing illegal is accepted as a default, and a version 1 peer on either side keeps
 * working and never has a state read slipped past it.
 */
class StateWireTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    private static final TopicPartition TP = new TopicPartition("contract-topic", 0);

    private static Set<CapabilityId> withState() {
        Set<CapabilityId> caps = new HashSet<>(ObservingBackend.ALL_OBSERVATION);
        caps.addAll(ObservingBackend.ALL_STATE);
        return caps;
    }

    // --- the mapping ---

    @Test
    void everyQueryKindAndGuaranteeSurvivesTheTrip() {
        List<StateQuery> queries = List.of(
                StateQuery.CommittedOffsets.allOf("g"),
                new StateQuery.CommittedOffsets("g", Set.of(TP, new TopicPartition("other", 3))),
                new StateQuery.PartitionOffsets(Set.of(TP)),
                new StateQuery.LogRead(TP, 17, ReadIsolation.READ_COMMITTED),
                new StateQuery.LogRead(TP, 1, ReadIsolation.READ_UNCOMMITTED),
                new StateQuery.GroupState("g"),
                new StateQuery.Topology(Set.of("a", "b"), Set.of("g")),
                new StateQuery.Topology(Set.of(),Set.of("same"),Set.of("same")),
                new StateQuery.Topology(Set.of(),Set.of(),Set.of("same")),
                StateQuery.Topology.ofTopics("a"));
        for (StateQuery query : queries) {
            for (ConsistencyGuarantee guarantee : ConsistencyGuarantee.values()) {
                ControlProto.ReadStateRequest wire = ControlProto.ReadStateRequest.newBuilder()
                        .setQuery(WireMapper.toWire(query))
                        .setMinimum(WireMapper.toWire(guarantee))
                        .setProtocolVersion(2)
                        .build();

                assertThat(WireMapper.fromWire(wire)).isEqualTo(new StateRequest(query, guarantee));
            }
        }
    }

    @Test
    void separateCoordinatorNamespacesSurviveTheWireTrip() {
        var query = new StateQuery.Topology(Set.of(), Set.of("same"), Set.of("same"));
        var value = new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("same",0)),List.of(new StateValue.TransactionCoordinator("same",1)));
        var snapshot = new StateSnapshot(query,new StateAnswer.Present(value),OptionalLong.of(42),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");
        assertThat(WireMapper.fromWire(WireMapper.toWire(snapshot))).isEqualTo(snapshot);
    }

    @Test
    void aSnapshotSurvivesTheTripAndAbsentStaysAbsent() {
        StateQuery log = new StateQuery.LogRead(TP, 10, ReadIsolation.READ_UNCOMMITTED);
        StateSnapshot snapshot = new StateSnapshot(
                log,
                new StateAnswer.Present(new StateValue.LogValue(
                        2,
                        5,
                        List.of(
                                new StateValue.LogRecord(2, "k".getBytes(), "v".getBytes()),
                                new StateValue.LogRecord(3, new byte[0], null),
                                new StateValue.LogRecord(4, null, new byte[0])),
                        true)),
                OptionalLong.of(41),
                ConsistencyGuarantee.AT_LEAST_FRONTIER,
                "test mechanism");

        assertThat(WireMapper.fromWire(WireMapper.toWire(snapshot))).isEqualTo(snapshot);
    }

    @Test
    void aGroupStateSurvivesTheTripAndANonexistentGroupIsNotAnEmptyOne() {
        StateQuery query = new StateQuery.GroupState("g");
        StateValue existing = new StateValue.GroupStateValue("g", true, "Stable", 3, List.of(
                new StateValue.GroupMemberState("m-1", java.util.Optional.of("instance-a"),
                        java.util.Map.of("t", Set.of(0, 2), "u", Set.of(1))),
                new StateValue.GroupMemberState("m-2", java.util.Optional.empty(), java.util.Map.of())));
        StateValue empty = new StateValue.GroupStateValue("g", true, "Empty", 4, List.of());
        StateValue absent = new StateValue.GroupStateValue("g", false, "", 0, List.of());
        for (StateValue value : List.of(existing, empty, absent)) {
            StateSnapshot snapshot = new StateSnapshot(
                    query, new StateAnswer.Present(value), OptionalLong.of(7), ConsistencyGuarantee.AT_LEAST_FRONTIER, "t");

            assertThat(WireMapper.fromWire(WireMapper.toWire(snapshot))).isEqualTo(snapshot);
        }
        assertThat(WireMapper.fromWire(WireMapper.toWire(new StateSnapshot(
                        query, new StateAnswer.Present(absent), OptionalLong.of(7), ConsistencyGuarantee.AT_LEAST_FRONTIER, "t")))
                .answer()).isNotEqualTo(new StateAnswer.Present(empty));
    }

    @Test
    void aTransactionStateSurvivesTheTripAndAnIdleOrNonexistentIdKeepsWhatItDoesNotState() {
        StateQuery query = new StateQuery.TransactionState("tx-1");
        StateValue open = new StateValue.TransactionStateValue("tx-1", true, "Ongoing", 7, 2, 45_000,
                OptionalLong.of(1_700_000_000_000L), List.of(TP, new TopicPartition("other", 3)));
        StateValue idle = new StateValue.TransactionStateValue("tx-1", true, "Empty", 7, 2, 45_000, OptionalLong.empty(), List.of());
        StateValue absent = new StateValue.TransactionStateValue("tx-1", false, "", 0, 0, 0, OptionalLong.empty(), List.of());
        for (StateValue value : List.of(open, idle, absent)) {
            StateSnapshot snapshot = new StateSnapshot(
                    query, new StateAnswer.Present(value), OptionalLong.of(7), ConsistencyGuarantee.AT_LEAST_FRONTIER, "t");

            assertThat(WireMapper.fromWire(WireMapper.toWire(snapshot))).isEqualTo(snapshot);
        }
        assertThat(WireMapper.fromWire(WireMapper.toWire(new StateSnapshot(
                        query, new StateAnswer.Present(idle), OptionalLong.of(7), ConsistencyGuarantee.AT_LEAST_FRONTIER, "t")))
                .answer().equals(new StateAnswer.Present(new StateValue.TransactionStateValue(
                        "tx-1", true, "Empty", 7, 2, 45_000, OptionalLong.of(1), List.of()))))
                .as("no start is invented for an idle producer").isFalse();
    }

    @Test
    void aGroupsProtocolSurvivesTheTripAndAbsentStaysAbsent() {
        StateQuery query = new StateQuery.GroupState("g");
        for (java.util.Optional<String> protocol : List.of(
                java.util.Optional.of("classic"), java.util.Optional.of("consumer"), java.util.Optional.<String>empty())) {
            StateSnapshot snapshot = new StateSnapshot(
                    query,
                    new StateAnswer.Present(new StateValue.GroupStateValue("g", true, "Stable", 3, List.of(), protocol)),
                    OptionalLong.of(7),
                    ConsistencyGuarantee.AT_LEAST_FRONTIER,
                    "t");

            assertThat(WireMapper.fromWire(WireMapper.toWire(snapshot))).isEqualTo(snapshot);
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new StateValue.GroupStateValue(
                        "g", true, "Stable", 1, List.of(), java.util.Optional.of("share")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aTopologySurvivesTheTripAndAnAbsentTopicOrEpochStaysAbsent() {
        StateQuery query = new StateQuery.Topology(Set.of("t", "gone"), Set.of("g"));
        StateValue value = new StateValue.TopologyValue(
                List.of(0, 1, 2),
                List.of(
                        new StateValue.TopicTopology("gone", false, "", 0, List.of()),
                        new StateValue.TopicTopology("t", true, "abcd", 3, List.of(
                                new StateValue.PartitionLeader(0, 1, java.util.OptionalInt.of(0)),
                                new StateValue.PartitionLeader(1, 2, java.util.OptionalInt.empty())))),
                List.of(new StateValue.GroupCoordinator("g", 2)));
        StateSnapshot snapshot = new StateSnapshot(
                query, new StateAnswer.Present(value), OptionalLong.of(7), ConsistencyGuarantee.AT_LEAST_FRONTIER, "t");

        assertThat(WireMapper.fromWire(WireMapper.toWire(snapshot))).isEqualTo(snapshot);
    }

    @Test
    void aMemberReportedTwiceOrAPartitionAssignedTwiceIsAProtocolViolationNotADefault() {
        ControlProto.GroupStateValue.Builder twice = ControlProto.GroupStateValue.newBuilder()
                .setGroup("g").setExists(true).setState("Stable").setEpoch(1)
                .addMembers(ControlProto.GroupMemberEntry.newBuilder().setMemberId("m"))
                .addMembers(ControlProto.GroupMemberEntry.newBuilder().setMemberId("m"));
        ControlProto.GroupStateValue.Builder doubled = ControlProto.GroupStateValue.newBuilder()
                .setGroup("g").setExists(true).setState("Stable").setEpoch(1)
                .addMembers(ControlProto.GroupMemberEntry.newBuilder().setMemberId("m")
                        .addAssignment(ControlProto.GroupAssignedTopic.newBuilder().setTopic("t")
                                .addPartitions(0).addPartitions(0)));
        for (ControlProto.GroupStateValue.Builder bad : List.of(twice, doubled)) {
            ControlProto.StateSnapshot wire = ControlProto.StateSnapshot.newBuilder()
                    .setQuery(WireMapper.toWire(new StateQuery.GroupState("g")))
                    .setPresent(ControlProto.StateValue.newBuilder().setGroupState(bad))
                    .setGuarantee(ControlProto.ConsistencyGuarantee.CONSISTENCY_GUARANTEE_UNORDERED)
                    .setProvenance("t")
                    .build();

            org.assertj.core.api.Assertions.assertThatThrownBy(() -> WireMapper.fromWire(wire))
                    .isInstanceOf(studio.goodlabs.kafka.kestrel.application.port.out.BackendError.TransportFailure.class);
        }
    }

    @Test
    void aSnapshotWithNoFrontierAndNoLastStableOffsetStaysWithout() {
        StateQuery offsets = new StateQuery.PartitionOffsets(Set.of(TP));
        StateSnapshot snapshot = StateSnapshot.unordered(
                offsets,
                new StateValue.PartitionOffsetsValue(Map.of(TP, new StateValue.PartitionOffset(0, 7, OptionalLong.empty()))),
                "test mechanism");

        ControlProto.StateSnapshot wire = WireMapper.toWire(snapshot);

        assertThat(wire.hasFrontier()).as("not stated is not zero").isFalse();
        assertThat(wire.getPresent().getPartitionOffsets().getOffsets(0).hasLastStableOffset()).isFalse();
        assertThat(WireMapper.fromWire(wire)).isEqualTo(snapshot);
    }

    @Test
    void unsupportedAndUnavailableAnswersAreKeptApartAndCarryTheirReason() {
        StateQuery committed = StateQuery.CommittedOffsets.allOf("g");

        for (StateAnswer answer : List.of(new StateAnswer.Unsupported("share group"), new StateAnswer.Unavailable("moving"))) {
            StateSnapshot snapshot =
                    new StateSnapshot(committed, answer, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, "p");

            assertThat(WireMapper.fromWire(WireMapper.toWire(snapshot))).isEqualTo(snapshot);
        }
    }

    @Test
    void aSnapshotThatIsNotAnAnswerIsAProtocolViolationNeverADefault() {
        ControlProto.StateSnapshot.Builder valid = WireMapper.toWire(StateSnapshot.unordered(
                        new StateQuery.PartitionOffsets(Set.of(TP)),
                        new StateValue.PartitionOffsetsValue(Map.of()),
                        "p"))
                .toBuilder();

        assertViolation(valid.clone().clearAnswer());
        assertViolation(valid.clone().setPresent(ControlProto.StateValue.getDefaultInstance()));
        assertViolation(valid.clone().clearQuery());
        assertViolation(valid.clone().setGuarantee(ControlProto.ConsistencyGuarantee.CONSISTENCY_GUARANTEE_UNSPECIFIED));
        assertViolation(valid.clone().setGuaranteeValue(99));
        assertViolation(valid.clone().setProvenance(""));
        assertViolation(valid.clone().setFrontier(-1));
        // a guarantee of ordering with no frontier is a claim nothing supports
        assertViolation(valid.clone().setGuarantee(ControlProto.ConsistencyGuarantee.CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER));
        // a value of another kind than the query it answers
        assertViolation(valid.clone().setPresent(ControlProto.StateValue.newBuilder()
                .setCommittedOffsets(ControlProto.CommittedOffsetsValue.getDefaultInstance())));
    }

    private static void assertViolation(ControlProto.StateSnapshot.Builder wire) {
        assertThatThrownBy(() -> WireMapper.fromWire(wire.build()))
                .isInstanceOfSatisfying(BackendError.TransportFailure.class, e ->
                        assertThat(e.getMessage()).contains("control protocol violation"));
    }

    @Test
    void aRequestWithoutAKindOrAGuaranteeIsRefusedByTheHostMapping() {
        assertThatThrownBy(() -> WireMapper.fromWire(ControlProto.ReadStateRequest.newBuilder()
                        .setMinimum(ControlProto.ConsistencyGuarantee.CONSISTENCY_GUARANTEE_UNORDERED)
                        .build()))
                .isInstanceOf(BackendError.TransportFailure.class);
        assertThatThrownBy(() -> WireMapper.fromWire(ControlProto.ReadStateRequest.newBuilder()
                        .setQuery(WireMapper.toWire(StateQuery.CommittedOffsets.allOf("g")))
                        .build()))
                .isInstanceOf(BackendError.TransportFailure.class);
    }

    // --- version 2 on the wire, and version 1 left alone ---

    @Test
    void aBackendThatSpeaksVersionTwoCarriesStateInspectionAndItsKinds() {
        assertThat(ControlProtocol.MAX_VERSION).isEqualTo(2);
        try (HostedFixture fixture = new HostedFixture(new ObservingBackend(withState(), 8, ObservingBackend.Flaw.NONE))) {
            GrpcClusterBackend backend = fixture.connect();

            assertThat(backend.protocolVersion()).isEqualTo(2);
            assertThat(backend.capabilities().supported()).containsAll(ObservingBackend.ALL_STATE);
            assertThat(backend.preflight(SPEC, Set.of(new CapabilityRequirement(CoreCapabilities.STATE_INSPECTION))))
                    .isInstanceOf(PreflightResult.Supported.class);
        }
    }

    @Test
    void aBackendThatSpeaksOnlyVersionOneKeepsWorkingAndCarriesNoStateEvenIfItSaysSo() {
        try (HostedFixture fixture =
                new HostedFixture(new ObservingBackend(withState(), 8, ObservingBackend.Flaw.NONE), 1, 1)) {
            GrpcClusterBackend backend = fixture.connect();

            assertThat(backend.protocolVersion()).isEqualTo(1);
            assertThat(backend.capabilities().supported())
                    .as("a version 1 connection cannot carry a state read")
                    .noneMatch(id -> id.value().startsWith("state."));
            assertThat(backend.capabilities().supports(CoreCapabilities.OBSERVATION)).as("the rest is unchanged").isTrue();
            assertThat(backend.preflight(SPEC, Set.of(new CapabilityRequirement(CoreCapabilities.STATE_INSPECTION))))
                    .isInstanceOfSatisfying(PreflightResult.Unsupported.class, unsupported -> {
                        assertThat(unsupported.missing()).contains(CoreCapabilities.STATE_INSPECTION);
                        assertThat(unsupported.reason()).contains("version 1");
                    });
            try (ClusterSession session = backend.start(SPEC)) {
                assertThat(session.runtimeCapabilities().supports(CoreCapabilities.STATE_INSPECTION)).isFalse();
                assertThatThrownBy(() -> session.state().snapshot(StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(TP)))))
                        .isInstanceOf(BackendError.CapabilityMissing.class);
            }
        }
    }

    @Test
    void aClientThatNegotiatedVersionOneCannotSlipAStateReadPastAVersionTwoBackend() {
        try (HostedFixture fixture = new HostedFixture(new ObservingBackend(withState(), 8, ObservingBackend.Flaw.NONE))) {
            KestrelControlGrpc.KestrelControlBlockingStub raw = KestrelControlGrpc.newBlockingStub(fixture.channel);
            ControlProto.NegotiateResponse negotiated = raw.negotiate(ControlProto.NegotiateRequest.newBuilder()
                    .setMinProtocolVersion(1)
                    .setMaxProtocolVersion(1)
                    .build());
            assertThat(negotiated.getCompatible()).isTrue();
            assertThat(negotiated.getProtocolVersion()).isEqualTo(1);
            raw.startSession(ControlProto.StartSessionRequest.newBuilder()
                    .setSessionId("old-client")
                    .setSpec(WireMapper.toWire(SPEC))
                    .build());

            ControlProto.ReadStateRequest.Builder request = ControlProto.ReadStateRequest.newBuilder()
                    .setSessionId("old-client")
                    .setQuery(WireMapper.toWire(new StateQuery.PartitionOffsets(Set.of(TP))))
                    .setMinimum(ControlProto.ConsistencyGuarantee.CONSISTENCY_GUARANTEE_UNORDERED)
                    .setProtocolVersion(1);

            assertThatThrownBy(() -> raw.readState(request.build()))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
            assertThatThrownBy(() -> raw.readState(request.clone().clearProtocolVersion().build()))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
            assertThat(raw.readState(request.clone().setProtocolVersion(2).build()).getSnapshot().getPresent().hasPartitionOffsets())
                    .as("the same read is fine when it says it is version 2")
                    .isTrue();
        }
    }

    @Test
    void aStateReadRefusedForAMissingCapabilityOrAnUnknownPartitionKeepsItsKindOverTheWire() {
        Set<CapabilityId> noLog = withState();
        noLog.remove(StateQueryIds.LOG);
        try (HostedFixture fixture = new HostedFixture(new ObservingBackend(noLog, 8, ObservingBackend.Flaw.NONE));
                ClusterSession session = fixture.connect().start(SPEC)) {
            assertThatThrownBy(() -> session.state().snapshot(StateRequest.unordered(
                            new StateQuery.LogRead(TP, 5, ReadIsolation.READ_UNCOMMITTED))))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                            assertThat(e.missing()).containsExactly(StateQueryIds.LOG));
            assertThatThrownBy(() -> session.state().snapshot(StateRequest.unordered(
                            new StateQuery.PartitionOffsets(Set.of(new TopicPartition("nope", 0))))))
                    .isInstanceOf(BackendError.NotFound.class);
        }
    }

    /** The ids the tests name, spelled once. */
    private static final class StateQueryIds {
        static final CapabilityId LOG = new CapabilityId("state.read.log");
    }
}
