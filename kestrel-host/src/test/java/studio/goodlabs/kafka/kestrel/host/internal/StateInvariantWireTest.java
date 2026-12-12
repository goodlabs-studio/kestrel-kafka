// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements;
import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorMovedOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The generic coordinator, transaction-state and group-state invariants over the wire (#525, S18, feature {@code scenario.state-invariants.v1}): each
 * kind is a member of the one {@code StateInvariantSpec}, decodes to the domain's own invariant, is part of the definition's identity, and a
 * definition that uses one derives the feature so a host without it refuses the definition before any change.
 */
class StateInvariantWireTest {

    private static final List<StateInvariant> KINDS = List.of(
            new StateInvariant.CoordinatorIs(CoordinatorKind.GROUP, "g", 1, List.of("before", "after")),
            new StateInvariant.CoordinatorIs(CoordinatorKind.TRANSACTION, "txn", 0, List.of("before")),
            new StateInvariant.CoordinatorChanged(CoordinatorKind.TRANSACTION, "txn", "before", "after"),
            new StateInvariant.TransactionClosed("closed", "txn"),
            new StateInvariant.GroupMembers("g", "now", 1, "", StateInvariant.MembershipRelation.ANY, ""),
            new StateInvariant.GroupMembers("g", "now", 1, "earlier", StateInvariant.MembershipRelation.DISJOINT, ""),
            new StateInvariant.GroupMembers("g", "now", 1, "", StateInvariant.MembershipRelation.ANY, "start"));

    private static PortableScenario definition(StateInvariant... invariants) {
        var scenario = new Scenario("authored.state-invariants", new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)), Set.of(),
                List.<Step>of(new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.<Assertion>of(new StateInvariantOracle("generic", List.of(invariants))), Duration.ofMinutes(1));
        return new PortableScenario(scenario, new WorkloadContract.Untyped());
    }

    @Test
    void everyKindCarriesAcrossTheWireAndBackToTheSameInvariant() {
        for (var invariant : KINDS) {
            var wire = DefinitionEncoder.assertion(new StateInvariantOracle("generic", List.of(invariant)), ActionRefs.Form.ID);
            assertThat(wire.getKindCase()).isEqualTo(RemoteProto.ScenarioAssertion.KindCase.STATE_INVARIANT);
            var definition = DefinitionEncoder.authored(definition(invariant));
            var decoded = RemoteScenarios.toPlan(definition, true).scenario().assertions().get(0);
            assertThat(decoded).as(invariant.toString()).isEqualTo(new StateInvariantOracle("generic", List.of(invariant)));
        }
    }

    @Test
    void eachKindIsPartOfTheDefinitionsIdentityAndTwoSpellingsOfTheSameFactAreTwoDefinitions() {
        var digests = KINDS.stream().map(k -> Fingerprint.ofDefinition(DefinitionEncoder.authored(definition(k)))).toList();
        assertThat(Set.copyOf(digests)).hasSameSizeAs(digests);
        // a specialised oracle and its generic invariant are different definitions: S18 adds the mechanism and consolidates nothing
        var specialised = new PortableScenario(new Scenario("authored.state-invariants", new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)), Set.of(),
                List.<Step>of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.<Assertion>of(new CoordinatorMovedOracle("txn", "before", "after")), Duration.ofMinutes(1)),
                new WorkloadContract.Untyped());
        var generic = definition(new StateInvariant.CoordinatorChanged(CoordinatorKind.TRANSACTION, "txn", "before", "after"));
        assertThat(Fingerprint.ofDefinition(DefinitionEncoder.authored(specialised))).isNotEqualTo(Fingerprint.ofDefinition(DefinitionEncoder.authored(generic)));
    }

    @Test
    void aDefinitionThatUsesOneRequiresTheFeatureAndOneThatDoesNotDoesNot() {
        for (var invariant : KINDS) {
            assertThat(ScenarioFeatureRequirements.of(definition(invariant))).as(invariant.toString()).contains(ScenarioFeatureRequirements.STATE_INVARIANTS);
        }
        assertThat(ScenarioFeatureRequirements.of(definition(new StateInvariant.EndOffset("w", new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t", 0),
                studio.goodlabs.kafka.kestrel.domain.assertion.Comparison.EXACTLY, 1)))).doesNotContain(ScenarioFeatureRequirements.STATE_INVARIANTS);
        assertThat(ScenarioFeatureRequirements.STATE_INVARIANTS).isEqualTo("scenario.state-invariants.v1");
    }

    @Test
    void aClaimThatLeavesOutWhatItStatesIsRefusedNotReadAsZero() {
        var noBroker = RemoteProto.StateInvariantSpec.newBuilder().setCoordinatorIs(RemoteProto.CoordinatorIsInvariant.newBuilder()
                .setKind(RemoteProto.CoordinatorKind.COORDINATOR_KIND_GROUP).setKey("g").addWitnesses("w")).build();
        var noKind = RemoteProto.StateInvariantSpec.newBuilder().setCoordinatorChanged(RemoteProto.CoordinatorChangedInvariant.newBuilder().setKey("g").setBefore("a").setAfter("b")).build();
        var noCount = RemoteProto.StateInvariantSpec.newBuilder().setGroupMembers(RemoteProto.GroupMembersInvariant.newBuilder().setGroup("g").setWitness("w")
                .setRelation(RemoteProto.MembershipRelation.MEMBERSHIP_RELATION_ANY)).build();
        var noRelation = RemoteProto.StateInvariantSpec.newBuilder().setGroupMembers(RemoteProto.GroupMembersInvariant.newBuilder().setGroup("g").setWitness("w").setCount(0)).build();
        for (var spec : List.of(noBroker, noKind, noCount, noRelation)) {
            var wire = DefinitionEncoder.authored(definition(KINDS.get(0))).toBuilder().clearAssertions()
                    .addAssertions(RemoteProto.ScenarioAssertion.newBuilder().setStateInvariant(RemoteProto.StateInvariantAssertion.newBuilder().setName("n").addInvariants(spec))).build();
            assertThatThrownBy(() -> RemoteScenarios.toPlan(wire, true)).as(spec.toString())
                    .isInstanceOfSatisfying(io.grpc.StatusRuntimeException.class, refused -> assertThat(refused.getStatus().getCode()).isEqualTo(io.grpc.Status.Code.INVALID_ARGUMENT));
        }
    }
}
