// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.host.HostLimits;
import studio.goodlabs.kafka.kestrel.host.RunLimits;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** Remote composition is a representation of the one shared transformation: same refusals, same output, no second semantics. */
class ComposeScenarioTest {
    private static final TopicPartition PARTITION = new TopicPartition("orders", 0);

    private final HostCore core = new HostCore(BackendRegistry.of(List.of()), Verifier.parse("sha-256:" + "0".repeat(64)),
            HostLimits.defaults(), true, true, true, true, RunLimits.defaults());

    private static RemoteProto.ErrorKind kind(StatusRuntimeException refused) {
        var status = io.grpc.protobuf.StatusProto.fromThrowable(refused);
        for (var any : status.getDetailsList()) {
            if (any.is(RemoteProto.ErrorDetail.class)) {
                try { return any.unpack(RemoteProto.ErrorDetail.class).getKind(); }
                catch (com.google.protobuf.InvalidProtocolBufferException bad) { throw new IllegalStateException(bad); }
            }
        }
        throw new AssertionError("no typed detail: " + refused.getStatus());
    }

    private RemoteProto.ScenarioDefinition baseWire() {
        return RemoteCatalogue.instantiate(core, "produce.before-apply-disconnect-idempotent", "2", Map.of("topic", "orders"), core.features()).getDefinition();
    }

    private static Step.Witness witness(String name) {
        return new Step.Witness(name, new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)), ConsistencyGuarantee.AT_LEAST_FRONTIER),
                Step.WitnessTiming.WHEN_REACHED);
    }

    private static RemoteProto.ScenarioExtension.Builder extension(String checkpoint, boolean intervention) {
        var assertion = new StateInvariantOracle("consumer expects end offset 1",
                List.of(new StateInvariant.EndOffset("consumer-check", PARTITION, Comparison.EXACTLY, 1)));
        return RemoteProto.ScenarioExtension.newBuilder().setName("extended-lost-response")
                .addCheckpoints(RemoteProto.CheckpointExtension.newBuilder().setCheckpoint(checkpoint)
                        .addBeforeResume(DefinitionEncoder.step(witness("consumer-check"))).setDeclareIntervention(intervention))
                .addAssertions(DefinitionEncoder.assertion(assertion, studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.Form.LEGACY_ORDINAL));
    }

    private RemoteProto.ComposeScenarioRequest.Builder request(RemoteProto.ScenarioExtension.Builder extension) {
        return RemoteProto.ComposeScenarioRequest.newBuilder().setBase(baseWire()).addRequiredFeatures("scenario.workload-contract.v1").setExtension(extension).addAllRequiredFeatures(core.features());
    }

    @Test void theRemoteOutputIsTheJavaCompositionEncodedWithANewIdentity() {
        var response = core.composeScenario(request(extension("baseline", false)).build());
        var out = response.getDefinition();
        assertThat(out.getName()).isEqualTo("extended-lost-response");
        assertThat(out.getRevision()).as("no inherited catalogue revision").isEmpty();
        assertThat(out.getParametersCount()).as("no inherited recipe identity").isZero();
        assertThat(out.getArgumentsCount()).isZero();
        var base = baseWire();
        assertThat(response.getBaseDefinitionDigest()).isEqualTo(
                core.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(base).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(core.features()).build())
                        .getDefinitionDigest());
        assertThat(response.getInspection().getDefinitionDigest()).as("the digest identifies the concrete output").isNotEqualTo(response.getBaseDefinitionDigest());
        assertThat(out.getStepsCount()).isEqualTo(base.getStepsCount() + 1);
        assertThat(out.getAssertionsCount()).isEqualTo(base.getAssertionsCount() + 1);

        // The Java composition of the same inputs is the same domain definition: compare through the one inspection.
        var javaBase = Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "2", Map.of("topic", "orders")).definition();
        var javaComposed = ScenarioValidation.compose(javaBase, new ScenarioExtension("extended-lost-response",
                List.of(new ScenarioExtension.Checkpoint(CheckpointRef.of("baseline"), List.of(witness("consumer-check")), false)),
                List.of(new StateInvariantOracle("consumer expects end offset 1",
                        List.of(new StateInvariant.EndOffset("consumer-check", PARTITION, Comparison.EXACTLY, 1))))));
        assertThat(response.getInspection().getRequiredCapabilityIdsList()).isEqualTo(ScenarioValidation.inspect(javaComposed).union().stream()
                .map(r -> r.id().value()).sorted().toList());
        // The returned concrete definition is an ordinary definition: it validates and runs through the same decoder.
        var revalidated = core.validateScenario(RemoteProto.ValidateScenarioRequest.newBuilder().setDefinition(out).addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(core.features()).build());
        assertThat(revalidated.getDefinitionDigest()).isEqualTo(response.getInspection().getDefinitionDigest());
    }

    @Test void anInterventionIsDeclaredOnTheExistingActorCheckpoint() {
        var response = core.composeScenario(request(extension("baseline", true)).build());
        assertThat(response.getDefinition().getWorkload().getActorPlan().getInterventionCheckpointsList()).containsExactly("baseline");
        assertThat(baseWire().getWorkload().getActorPlan().getInterventionCheckpointsList()).isEmpty();
    }

    @Test void refusalsAreTypedAndAtomic() {
        assertThatThrownBy(() -> core.composeScenario(request(extension("no-such-checkpoint", false)).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT));
        // A step that would consume the workload's own synchronization is not an extension.
        var bad = RemoteProto.ScenarioExtension.newBuilder().setName("bad").addCheckpoints(RemoteProto.CheckpointExtension.newBuilder()
                .setCheckpoint("baseline").addBeforeResume(DefinitionEncoder.step(new Step.ResumeWorkload("baseline"))));
        assertThatThrownBy(() -> core.composeScenario(request(bad).build())).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT));
        // A base that needs a feature the caller did not declare is refused before anything is composed.
        assertThatThrownBy(() -> core.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(baseWire()).addRequiredFeatures("scenario.workload-contract.v1")
                .setExtension(extension("baseline", false)).build())).isInstanceOfSatisfying(StatusRuntimeException.class,
                e -> assertThat(kind(e)).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED));
    }

    @Test void aBaseWithVariantsAndADeclaredClientIsComposedAndEncodedLosslessly() {
        java.util.List<Step> paused = java.util.List.of(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("pause"),
                new Step.ResumeWorkload("pause"), new Step.AwaitWorkload());
        var client = studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile.declared("my-client", Set.of());
        var scenario = new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario("variants", new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification(
                1, List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("orders", 1)), studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget.of(3, 7)),
                Set.of(), List.of(), List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(java.util.Optional.empty(), 1)),
                java.time.Duration.ofSeconds(30), new studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility(
                        studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements.none(), client),
                List.of(new studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant("a", studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements.of(
                                studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement.Feature.enabledAtLevel(
                                        new studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureId("transaction.version"), 2)), paused,
                                List.of(new studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise.ApiVersionObserved(
                                        studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(0),
                                        new studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange((short) 3, (short) 9)))),
                        new studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant("b", studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements.none(), paused)));
        var base = DefinitionEncoder.authored(new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(scenario, new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.Untyped()));
        var ext = RemoteProto.ScenarioExtension.newBuilder().setName("extended").addCheckpoints(RemoteProto.CheckpointExtension.newBuilder()
                .setCheckpoint("pause").addBeforeResume(DefinitionEncoder.step(witness("check")))).build();
        var out = core.composeScenario(RemoteProto.ComposeScenarioRequest.newBuilder().setBase(base).addRequiredFeatures("scenario.workload-contract.v1").setExtension(ext).addAllRequiredFeatures(core.features()).build());
        assertThat(out.getDefinition().getVariantsCount()).isEqualTo(2);
        assertThat(out.getDefinition().getVariants(1).getStepsCount()).isEqualTo(5);
        assertThat(out.getDefinition().getClient().getLibrary()).isEqualTo("my-client");
        assertThat(out.getDefinition().getVariants(0).getApplicabilityCount()).as("applicability survives").isEqualTo(1);
        assertThat(out.getDefinition().getVariants(0).getPremisesCount()).as("premises survive").isEqualTo(1);
    }

    @Test void statedCapabilityRequirementsSurviveCompositionAndRoundTripThroughTheWire() {
        var scenario = new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario("stated", new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification(
                1, List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("orders", 1)), studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget.of(3, 7)),
                Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement.of("z.extra"), studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement.of("a.extra")),
                List.of(new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(java.util.Optional.empty(), 1)), java.time.Duration.ofSeconds(30));
        var wire = DefinitionEncoder.authored(new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(scenario, new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.Untyped()));
        assertThat(wire.getStatedCapabilityIdsList()).containsExactly("a.extra", "z.extra");

        var decoded = RemoteScenarios.toPlan(wire, true);
        assertThat(decoded.definition().scenario().requirements()).isEqualTo(scenario.requirements());
        assertThat(studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation.inspect(decoded.definition()).union())
                .containsAll(scenario.requirements());
        // Identity covers the set, not its order or repetition, and a definition that states none keeps its digest.
        var reordered = wire.toBuilder().clearStatedCapabilityIds().addStatedCapabilityIds("z.extra").addStatedCapabilityIds("a.extra").addStatedCapabilityIds("a.extra").build();
        assertThat(Fingerprint.ofDefinition(reordered)).isEqualTo(Fingerprint.ofDefinition(wire));
        assertThat(Fingerprint.ofDefinition(wire.toBuilder().clearStatedCapabilityIds().build())).isNotEqualTo(Fingerprint.ofDefinition(wire));
    }
}
