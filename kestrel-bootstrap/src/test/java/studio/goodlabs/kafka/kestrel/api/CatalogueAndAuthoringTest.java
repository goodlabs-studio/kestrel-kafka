// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Fragment;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/** Discovery, binding, inspection and authoring on the public facade; none of it provisions a backend. */
class CatalogueAndAuthoringTest {
    private static final Duration BOUND = Duration.ofSeconds(30);

    private static Kestrel kestrel() {
        // No backend is registered: every operation below must be pure.
        return Kestrel.builder().sharedRegistry(studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry.of(List.of())).build();
    }

    /** The definition part of the preflight of a definition declaring an external workload: nothing about a binding or a backend. */
    private static Preflight.Check definitionCheck(Kestrel k, studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition) {
        return k.scenarios().preflight(ExecutionRequest.of(definition).on(ExecutionTarget.of("kfake"))
                .external(ExternalWorkloadBinding.untyped(studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile.undeclared()))).definition();
    }

    private static Fragment endOffsetProbe() {
        var topic = Fragment.Parameter.string("topic", "[a-z]+", Optional.empty());
        var witness = new Step.Witness("end-${topic}", new StateRequest(
                new StateQuery.PartitionOffsets(Set.of(new TopicPartition("${topic}", 0))), ConsistencyGuarantee.AT_LEAST_FRONTIER),
                Step.WitnessTiming.AFTER_WORKLOAD);
        return new Fragment("end-offset-probe", List.of(topic), List.of(witness));
    }

    private static ScenarioBuilder authored(String topic) {
        var partition = new TopicPartition(topic, 0);
        return ScenarioBuilder.named("custom-experiment")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(topic, 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload())
                .include(endOffsetProbe(), Map.of("topic", topic))
                .assertions(new StateInvariantOracle("nothing written", List.of(
                        new StateInvariant.EndOffset("end-" + topic, partition, Comparison.EXACTLY, 0))))
                .deadline(BOUND);
    }

    @Test void theCatalogueIsOneVocabularyAndTheSecondOneThatBoundEveryEntryWithDefaultsIsGone() {
        var methods = java.util.Arrays.stream(Kestrel.CatalogueAccess.class.getDeclaredMethods())
                .filter(m -> java.lang.reflect.Modifier.isPublic(m.getModifiers())).map(java.lang.reflect.Method::getName).sorted().toList();
        assertEquals(List.of("describe", "descriptors", "instantiate"), methods);
    }

    @Test void discoveryListsEveryExactRevisionAndDescribeNeverBindsDefaults() throws Exception {
        try (var k = kestrel()) {
            var descriptors = k.catalogue().descriptors();
            assertEquals(Catalogue.list().size(), descriptors.size());
            var lost = k.catalogue().describe(new Catalogue.Reference(Catalogue.PRODUCE, "10"));
            assertEquals(Catalogue.WorkloadForm.ACTOR_PLAN, lost.workloadForm());
            assertEquals(List.of("topic", "prefix"), lost.parameters().stream().map(Fragment.Parameter::name).toList());
        }
    }

    @Test void instantiationRetainsCanonicalBoundArgumentsAndPinsTheExactRevision() throws Exception {
        try (var k = kestrel()) {
            var ref = new Catalogue.Reference(Catalogue.PRODUCE, "10");
            var bound = k.catalogue().instantiate(ref, Arguments.of("topic", "orders"));
            assertEquals(Map.of("topic", "orders", "prefix", ""), bound.arguments());
            assertEquals("10", bound.revision());
            assertEquals("5", k.catalogue().instantiate(new Catalogue.Reference(Catalogue.OFFSET, "5"), Arguments.none()).revision());
        }
    }

    @Test void anUnknownReferenceIsNotFoundAndInvalidArgumentsAreInvalidInput() throws Exception {
        try (var k = kestrel()) {
            var unknown = new Catalogue.Reference(Catalogue.PRODUCE, "latest");
            assertThrows(NoSuchElementException.class, () -> k.catalogue().describe(unknown));
            assertThrows(NoSuchElementException.class, () -> k.catalogue().instantiate(unknown, Arguments.none()));
            var ref = new Catalogue.Reference(Catalogue.PRODUCE, "10");
            assertThrows(IllegalArgumentException.class, () -> k.catalogue().instantiate(ref, Arguments.of("nope", "x")));
            assertThrows(IllegalArgumentException.class, () -> k.catalogue().instantiate(ref, Arguments.of("topic", "9 bad topic")));
            var offset = new Catalogue.Reference(Catalogue.OFFSET, "5");
            assertThrows(IllegalArgumentException.class, () -> k.catalogue().instantiate(offset, Arguments.of("offset", "999")));
        }
    }

    @Test void inspectionReportsTheUnionAndEachVariantWithoutSelectingOne() throws Exception {
        try (var k = kestrel()) {
            var plain = k.catalogue().instantiate(new Catalogue.Reference(Catalogue.PRODUCE, "10"), Arguments.none()).definition();
            var flat = k.scenarios().inspect(plain);
            assertTrue(flat.variants().isEmpty());
            assertEquals(plain.scenario().requiredCapabilities(), flat.union());

            var base = authored("orders").build();
            var inject = studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate(Catalogue.PRODUCE, "10", Map.of())
                    .scenario().steps().stream().filter(Step.Inject.class::isInstance).toList();
            List<Step> plainSteps = List.of(new Step.StartWorkload(), new Step.AwaitWorkload());
            var withFault = new java.util.ArrayList<Step>(plainSteps);
            withFault.addAll(0, inject);
            var variants = ScenarioBuilder.named("two-ways").cluster(base.cluster()).assertions(base.assertions().toArray(new studio.goodlabs.kafka.kestrel.domain.assertion.Assertion[0]))
                    .deadline(BOUND)
                    .variants(new ScenarioVariant("quiet", CompatibilityRequirements.none(), plainSteps),
                            new ScenarioVariant("faulted", CompatibilityRequirements.none(), withFault)).build();
            var requirements = k.scenarios().inspect(new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(variants, new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.Untyped()));
            assertEquals(List.of("quiet", "faulted"), requirements.variants().stream().map(v -> v.name()).toList(), "declaration order");
            var quiet = requirements.variants().get(0).requirements();
            var faulted = requirements.variants().get(1).requirements();
            assertTrue(faulted.containsAll(quiet) && faulted.size() > quiet.size(), "the faulted variant needs more, shared requirements included");
            var union = new java.util.HashSet<>(quiet);
            union.addAll(faulted);
            assertEquals(union, requirements.union());
        }
    }

    @Test void inspectionRefusesAnInvalidDefinitionWithTheValidationDetail() throws Exception {
        try (var k = kestrel()) {
            var noWorkloadLifecycle = authored("orders").buildExternalPortable();
            assertEquals(Preflight.Status.ESTABLISHED, definitionCheck(k, noWorkloadLifecycle).status());
            var bad = ScenarioBuilder.named("bad").cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)))
                    .steps(new Step.AwaitWorkload()).assertions(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1))
                    .deadline(BOUND).buildExternalPortable();
            var preflight = k.scenarios().preflight(ExecutionRequest.of(bad).on(ExecutionTarget.of("kfake"))
                    .external(ExternalWorkloadBinding.untyped(studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile.undeclared())));
            var outcome = preflight.refusal().orElseThrow();
            assertEquals(Preflight.Status.REFUSED, preflight.definition().status());
            var thrown = assertThrows(IllegalArgumentException.class, () -> k.scenarios().inspect(bad));
            assertEquals(((ScenarioOutcome.Invalid) outcome).detail(), thrown.getMessage());
        }
    }

    @Test void anAuthoredExperimentExpandsAFragmentAndBuildsAnExternalDefinition() throws Exception {
        try (var k = kestrel()) {
            var experiment = authored("orders").buildExternalPortable();
            assertTrue(experiment.hasWorkload());
            assertTrue(experiment.actorPlan().isEmpty());
            assertEquals("end-orders", ((Step.Witness) experiment.scenario().steps().get(2)).name());
            assertEquals(Preflight.Status.ESTABLISHED, definitionCheck(k, experiment).status());
            assertFalse(k.scenarios().inspect(experiment).union().isEmpty());
            assertTrue(k.scenarios().preflight(ExecutionRequest.of(experiment).on(ExecutionTarget.of("kfake")).external(ExternalWorkloadBinding.untyped(
                    studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile.undeclared()))).refusal().isEmpty());
        }
    }

    @Test void fragmentArgumentsAreCheckedExactlyAsTheCanonicalFragmentContractChecksThem() {
        var fragment = endOffsetProbe();
        var builder = ScenarioBuilder.named("x");
        assertThrows(IllegalArgumentException.class, () -> builder.include(fragment, Map.of()), "required, no default");
        assertThrows(IllegalArgumentException.class, () -> builder.include(fragment, Map.of("topic", "orders", "extra", "1")), "undeclared argument");
        assertThrows(IllegalArgumentException.class, () -> builder.include(fragment, Map.of("topic", "NOT LOWER")), "constraint violated");
        assertThrows(NullPointerException.class, () -> builder.include(null, Map.of()));
    }
}
