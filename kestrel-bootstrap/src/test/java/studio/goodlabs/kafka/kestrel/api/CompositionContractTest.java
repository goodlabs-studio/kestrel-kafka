// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Derivation;
import studio.goodlabs.kafka.kestrel.domain.scenario.Footprint;
import studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot;
import studio.goodlabs.kafka.kestrel.domain.scenario.Lineage;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/**
 * Composition: the base is carried whole, an additive extension only adds what is neutral under a slot the base declares, and every
 * refusal is atomic (consolidation design 5.5, #525 S6). A change that cannot be shown neutral is a derived definition.
 */
class CompositionContractTest {
    private static final TopicPartition PARTITION = new TopicPartition("orders", 0);
    private static final Footprint WITNESS = Footprint.requests(1, 2, 3).onTopics("orders").openingConnection();

    private static Kestrel kestrel() {
        return Kestrel.builder().sharedRegistry(studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry.of(List.of())).build();
    }

    private static Catalogue.Entry entry() {
        return Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders"));
    }

    private static PortableScenario base() { return entry().definition(); }

    /** The base as its author may revise it: a slot at its "baseline" pause for an independent witness of the topic. */
    private static PortableScenario slotted(PortableScenario base) {
        return new PortableScenario(base.scenario(), base.workload(),
                List.of(InsertionSlot.atCheckpoint("at-baseline", CheckpointRef.of("baseline"), WITNESS, "neutrality/lost-response-witness")), Optional.empty());
    }

    private static Step.Witness extraWitness(String name) {
        return new Step.Witness(name, new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)),
                ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.WHEN_REACHED);
    }

    private static Assertion extraAssertion(String witness, long end) {
        return new StateInvariantOracle("consumer expects end offset " + end, List.of(new StateInvariant.EndOffset(witness, PARTITION, Comparison.EXACTLY, end)));
    }

    private static ScenarioExtension extension(String checkpoint, boolean intervention) {
        return new ScenarioExtension("extended-lost-response",
                List.of(new ScenarioExtension.Checkpoint(CheckpointRef.of(checkpoint), List.of(extraWitness("consumer-check")), intervention)),
                List.of(), List.of(extraAssertion("consumer-check", 1)));
    }

    @Test void theExtensionIsInsertedBeforeTheResumeAndTheBaseIsCarriedWhole() throws Exception {
        try (var k = kestrel()) {
            var base = slotted(base());
            var baseSteps = List.copyOf(base.scenario().steps());
            var baseAssertions = List.copyOf(base.scenario().assertions());
            var composed = k.scenarios().compose(base, extension("baseline", false));

            assertEquals("extended-lost-response", composed.scenario().name(), "a new authored name");
            var steps = composed.scenario().steps();
            int resume = steps.indexOf(new Step.ResumeWorkload("baseline"));
            assertEquals("consumer-check", ((Step.Witness) steps.get(resume - 1)).name(), "immediately before the resume");
            var withoutExtra = new ArrayList<>(steps);
            withoutExtra.remove(resume - 1);
            assertEquals(baseSteps, withoutExtra, "every base step, in order");
            assertEquals(baseAssertions, composed.scenario().assertions().subList(0, baseAssertions.size()), "base obligations first, unweakened");
            assertEquals(baseAssertions.size() + 1, composed.scenario().assertions().size());
            assertEquals(base.actorPlan(), composed.actorPlan(), "actor operations and ordinals are untouched");
            assertEquals(baseSteps, base.scenario().steps(), "the base was never edited in place");
            assertEquals(Optional.of(Lineage.extending(DefinitionDigest.of(base).orElseThrow())), composed.lineage(), "the base digest is the lineage");
            assertNotEquals(DefinitionDigest.of(base), DefinitionDigest.of(composed), "its own digest");
            assertEquals(Preflight.Status.ESTABLISHED, k.scenarios().preflight(ExecutionRequest.of(composed).on(ExecutionTarget.of("kfake"))
                    .external(ExternalWorkloadBinding.untyped(studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile.undeclared()))).definition().status());
            assertFalse(k.scenarios().inspect(composed).union().isEmpty());
        }
    }

    @Test void aCatalogueEntryIsComposedUnderItsOwnDigestAndAWitnessWithoutASlotIsADerivedDefinition() throws Exception {
        try (var k = kestrel()) {
            var entry = entry();
            var message = assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(entry, extension("baseline", false))).getMessage();
            assertTrue(message.contains("step Witness at checkpoint 'baseline' cannot be established as experiment-neutral for this definition; use a derived definition"), message);
            // an obligation about existing evidence adds no step and needs no slot; its lineage is the catalogue entry's own digest
            var obligation = new ScenarioExtension("with-obligation", List.of(), List.of(),
                    List.of(extraAssertion("retry", 2)));
            var composed = k.scenarios().compose(entry, obligation);
            assertEquals(DefinitionDigest.of(entry).orElseThrow(), composed.lineage().orElseThrow().baseDigest());
            assertNotEquals(DefinitionDigest.of(base()).orElseThrow(), composed.lineage().orElseThrow().baseDigest(), "an entry's digest carries its revision");
        }
    }

    @Test void aMissingAnAmbiguousOrNestedAnchorIsRefusedAtomically() throws Exception {
        try (var k = kestrel()) {
            var base = slotted(base());
            assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(base, extension("no-such-checkpoint", false)));
            // The same pause twice in the extension is ambiguous about which insertion comes first.
            var twice = new ScenarioExtension("twice", List.of(
                    new ScenarioExtension.Checkpoint(CheckpointRef.of("baseline"), List.of(extraWitness("a")), false),
                    new ScenarioExtension.Checkpoint(CheckpointRef.of("baseline"), List.of(extraWitness("b")), false)), List.of(), List.of());
            assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(base, twice));
            // A base whose pause appears twice cannot say where the steps belong.
            var steps = new ArrayList<>(base.scenario().steps());
            steps.addAll(List.of(new Step.AwaitWorkloadCheckpoint("baseline"), new Step.ResumeWorkload("baseline")));
            var duplicated = new PortableScenario(new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario("dup", base.scenario().cluster(),
                    base.scenario().requirements(), steps, base.scenario().assertions().stream().filter(x -> !(x instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle) && !(x instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle)).toList(), base.scenario().deadline(), base.scenario().compatibility(),
                    List.of()), new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.Untyped());
            var slottedDuplicate = new PortableScenario(duplicated.scenario(), duplicated.workload(), base.slots(), Optional.empty());
            assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(slottedDuplicate, extension("baseline", false)));
            assertEquals(base().scenario().steps(), base.scenario().steps(), "nothing partial leaked into the base");
        }
    }

    @Test void anExtensionStepMayNotCreateOrConsumeSynchronizationOrChangeTheWorkload() throws Exception {
        try (var k = kestrel()) {
            var base = slotted(base());
            for (var forbidden : List.<Step>of(new Step.AwaitWorkloadCheckpoint("extra"), new Step.ResumeWorkload("baseline"),
                    new Step.StartWorkload(), new Step.AwaitWorkload(), new Step.AwaitSignal("outside"))) {
                var bad = new ScenarioExtension("bad", List.of(new ScenarioExtension.Checkpoint(CheckpointRef.of("baseline"), List.of(forbidden), false)), List.of(), List.of());
                assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(base, bad), forbidden.getClass().getSimpleName());
            }
        }
    }

    @Test void aWitnessThatRepeatsABaseNameOrAnAssertionThatRepeatsOneIsRefusedSoNoVerdictIsAmbiguous() throws Exception {
        try (var k = kestrel()) {
            var base = slotted(base());
            var clash = new ScenarioExtension("clash", List.of(new ScenarioExtension.Checkpoint(CheckpointRef.of("baseline"), List.of(extraWitness("before")), false)), List.of(), List.of());
            assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(base, clash));
            var repeated = new ScenarioExtension("repeat", List.of(), List.of(), List.of(base.scenario().assertions().get(0)));
            assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(base, repeated));
            var blank = new ScenarioExtension(" ", List.of(), List.of(), List.of());
            assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(base, blank));
        }
    }

    @Test void aProductInterventionIsNotNeutralSoItIsADerivedDefinitionThatDeclaresItOnAnExistingActorCheckpoint() throws Exception {
        try (var k = kestrel()) {
            var base = slotted(base());
            assertEquals(List.of(), base.actorPlan().orElseThrow().interventionCheckpoints());
            var refused = assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(base, extension("baseline", true))).getMessage();
            assertTrue(refused.contains("product intervention") && refused.contains("use a derived definition"), refused);
            // The derivation is the way: it declares the intervention, restates what it keeps and records where it came from.
            var derived = k.scenarios().derive(Derivation.from(base).renamed("lost-response-with-intervention").restateAll()
                    .atCheckpoint("baseline", true, extraWitness("consumer-check")).assertThat(extraAssertion("consumer-check", 1)).build());
            assertEquals(List.of("baseline"), derived.actorPlan().orElseThrow().interventionCheckpoints());
            assertEquals(base.actorPlan().orElseThrow().actions(), derived.actorPlan().orElseThrow().actions());
            assertEquals(Lineage.Kind.DERIVATION, derived.lineage().orElseThrow().kind());
            assertEquals(DefinitionDigest.of(base).orElseThrow(), derived.lineage().orElseThrow().baseDigest());
            assertTrue(derived.slots().isEmpty(), "a slot is a contract about the experiment it was declared for");
            // An untyped workload has no intervention vocabulary to extend.
            var untyped = ScenarioBuilder.named("untyped").cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)))
                    .assertions(new RequestObservedAssertion(Optional.empty(), 1)).deadline(Duration.ofSeconds(30))
                    .steps(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("baseline"), new Step.ResumeWorkload("baseline"), new Step.AwaitWorkload())
                    .buildExternalPortable();
            var onLegacy = Derivation.from(untyped).renamed("legacy-derived").restateAll()
                    .atCheckpoint("baseline", true, extraWitness("consumer-check")).build();
            assertThrows(IllegalArgumentException.class, () -> k.scenarios().derive(onLegacy));
        }
    }

    @Test void everyVariantMustHaveTheAnchorAndEachIsExtended() throws Exception {
        try (var k = kestrel()) {
            var cluster = new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7));
            List<Step> paused = List.of(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("pause"), new Step.ResumeWorkload("pause"),
                    new Step.AwaitWorkload());
            var both = ScenarioBuilder.named("variants").cluster(cluster).assertions(new RequestObservedAssertion(Optional.empty(), 1))
                    .deadline(Duration.ofSeconds(30))
                    .variants(new ScenarioVariant("a", CompatibilityRequirements.none(), paused),
                            new ScenarioVariant("b", CompatibilityRequirements.none(), paused)).buildExternalPortable();
            var slot = InsertionSlot.atCheckpoint("at-pause", CheckpointRef.of("pause"), WITNESS, "neutrality/variants");
            var slottedBoth = new PortableScenario(both.scenario(), both.workload(), List.of(slot), Optional.empty());
            var extended = k.scenarios().compose(slottedBoth, new ScenarioExtension("both-extended",
                    List.of(new ScenarioExtension.Checkpoint(CheckpointRef.of("pause"), List.of(extraWitness("check")), false)), List.of(), List.of()));
            for (var variant : extended.scenario().variants()) {
                assertEquals("check", ((Step.Witness) variant.steps().get(2)).name(), variant.name());
            }
            var onlyOne = ScenarioBuilder.named("uneven").cluster(cluster).assertions(new RequestObservedAssertion(Optional.empty(), 1))
                    .deadline(Duration.ofSeconds(30))
                    .variants(new ScenarioVariant("a", CompatibilityRequirements.none(), paused),
                            new ScenarioVariant("b", CompatibilityRequirements.none(),
                                    List.of(new Step.StartWorkload(), new Step.AwaitWorkload()))).buildExternalPortable();
            // A slot declares a pause of the whole definition: where one variant has no such pause there is nowhere to declare it.
            assertThrows(IllegalArgumentException.class, () -> new PortableScenario(onlyOne.scenario(), onlyOne.workload(), List.of(slot), Optional.empty()));
            assertThrows(IllegalArgumentException.class, () -> k.scenarios().compose(onlyOne, new ScenarioExtension("uneven-extended",
                    List.of(new ScenarioExtension.Checkpoint(CheckpointRef.of("pause"), List.of(extraWitness("check")), false)), List.of(), List.of())));
        }
    }
}
