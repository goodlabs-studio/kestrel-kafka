// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Derivation;
import studio.goodlabs.kafka.kestrel.domain.scenario.Footprint;
import studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot;
import studio.goodlabs.kafka.kestrel.domain.scenario.Lineage;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;

/**
 * Workflow W5 (compose), end to end through the public API against the real kfake sidecar with real Kafka clients (consolidation design
 * 5.5, #525 S6). A catalogue experiment is revised by its author to declare where an independent read may be added (the slot: a contract
 * the author states and these fixtures exercise, never a proof of noninterference); a reusable parameterised fragment is added at
 * the slots with different parameters; every original obligation is still judged and passes; a read without a slot is refused even though
 * it is read-only; and a deliberate change is a derived definition with lineage. The Go suite makes the same compositions remotely
 * ({@code workflow_compose_test.go}) and the host test requires the same canonical definition and digest.
 */
class ComposeWorkflowTest {
    private static final Catalogue.Reference LOST_RESPONSE = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5");
    private static final String TOPIC = "orders";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
    private static final String NOT_NEUTRAL = "cannot be established as experiment-neutral for this definition; use a derived definition";

    /** What an independent reader of the topic does: metadata, offsets and records from a connection of its own. */
    private static final Footprint READER = Footprint.requests(1, 2, 3).onTopics(TOPIC).openingConnection();

    private static Catalogue.ExpectedRecord record(long offset, String value) { return new Catalogue.ExpectedRecord(0, offset, null, value); }

    // --8<-- [start:compose-fragment]
    /**
     * A reusable, parameterised fragment: an independent read of what must be visible, named by the prefix of this use. The read is a request (how much to read); what
     * it must return is the fragment's own statement, which the extension carries beside it.
     */
    private static PlannedAction visibleCheck(String prefix, List<Catalogue.ExpectedRecord> expected) {
        var read = fragment(prefix, expected);
        return new PlannedAction(read.ref().id(), read.action());
    }

    private static studio.goodlabs.kafka.kestrel.domain.assertion.Assertion visibleStatement(String prefix, List<Catalogue.ExpectedRecord> expected) {
        return fragment(prefix, expected).plan().assertions(TOPIC).reads().orElseThrow();
    }

    /** The fragment: the read, named by this use's prefix, with the statement of what it must return attached beside it. */
    private static Fragment fragment(String prefix, List<Catalogue.ExpectedRecord> expected) {
        var plan = new studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder();
        var read = plan.operation(prefix + "-read", new ActorWorkload.Readback(ActorWorkload.ReadExtent.of(expected)))
                .expecting(studio.goodlabs.kafka.kestrel.domain.scenario.Expect.readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED, expected));
        return new Fragment(plan, read);
    }

    private record Fragment(studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder plan, studio.goodlabs.kafka.kestrel.domain.scenario.Operation read) {
        studio.goodlabs.kafka.kestrel.domain.identity.ActionRef ref() { return read.ref(); }
        ActorWorkload.Action action() { return read.action(); }
    }
    // --8<-- [end:compose-fragment]

    private static ExecutionRequest.Hosted<WorkloadObservations> managed(PortableScenario definition, ExecutionTarget target) {
        return ExecutionRequest.of(definition).on(target).policy(JUDGED).managed(KafkaActorExecutorProvider.REFERENCE);
    }

    private static List<String> assertionNames(Object outcome) {
        var assertions = outcome instanceof ScenarioOutcome.Passed passed ? passed.assertions() : ((ScenarioOutcome.Failed) outcome).assertions();
        return assertions.stream().map(AssertionResult::assertion).toList();
    }

    @Test void anExtensionAddsObligationsWithoutWeakeningTheBase() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", TOPIC));
            var base = entry.definition();
            // An obligation about evidence the experiment already collects adds no step and no action, so it needs no slot.
            var passing = new StateInvariantOracle("the application sent exactly two records by the retry",
                    List.of(new StateInvariant.EndOffset("retry", PARTITION, Comparison.EXACTLY, 2)));
            var failing = new StateInvariantOracle("the application sent exactly five records by the retry",
                    List.of(new StateInvariant.EndOffset("retry", PARTITION, Comparison.EXACTLY, 5)));
            var composed = kestrel.scenarios().compose(entry, new ScenarioExtension("lost-response-with-obligation", List.of(), List.of(), List.of(passing)));
            var wrong = kestrel.scenarios().compose(entry, new ScenarioExtension("lost-response-with-wrong-obligation", List.of(), List.of(), List.of(failing)));

            assertThat(composed.lineage()).contains(Lineage.extending(DefinitionDigest.of(entry).orElseThrow()));
            assertThat(composed.scenario().assertions()).startsWith(base.scenario().assertions().toArray(new studio.goodlabs.kafka.kestrel.domain.assertion.Assertion[0]));
            try (var run = kestrel.scenarios().start(managed(composed, target))) {
                var result = run.await(Duration.ofMinutes(5));
                Kestrel.assertPassed(result.scenario());
                // The original obligations and the added one are all judged: the base is never edited and never waived.
                assertThat(assertionNames(result.scenario().outcome())).containsAll(base.scenario().assertions().stream()
                        .map(studio.goodlabs.kafka.kestrel.domain.assertion.Assertion::name).collect(Collectors.toList()))
                        .contains(passing.name());
                assertThat(run.provenance().lineage()).as("the run records the base it was composed from").isEqualTo(composed.lineage());
                assertThat(run.provenance().definitionDigest()).isEqualTo(DefinitionDigest.of(composed)).isNotEqualTo(DefinitionDigest.of(entry));
            }
            try (var run = kestrel.scenarios().start(managed(wrong, target))) {
                var outcome = run.await(Duration.ofMinutes(5)).scenario().outcome();
                assertThat(outcome).as("an added failing obligation is a failure, never converted to a pass").isInstanceOf(ScenarioOutcome.Failed.class);
                assertThat(((ScenarioOutcome.Failed) outcome).assertions()).filteredOn(a -> !a.passed()).extracting(AssertionResult::assertion)
                        .containsExactly(failing.name());
            }
        }
    }

    @Test void aConsumerInsertsAtANamedSlotWithoutNamingAnyActionOfTheRecipe() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", TOPIC));
            // --8<-- [start:compose-slot]
            // The catalogue revision declares where an independent read may be added, by descriptive id: the consumer inserts at a slot and never
            // names a position of the recipe's plan. A slot is a contract its author states and the neutrality fixture below exercises, not a proof.
            assertThat(entry.slots()).extracting(InsertionSlot::id).containsExactly("after-retry", "before-close");
            // The same fragment, used twice with different parameters: each use has its own identity and its own evidence reference.
            var composed = kestrel.scenarios().compose(entry, ScenarioExtension.named("lost-response-with-visible-checks")
                    .at("after-retry", visibleCheck("early", List.of(record(0, "before"), record(1, "retried"))))
                    .at("before-close", visibleCheck("late", List.of(record(0, "before"))))
                    .assertThat(visibleStatement("early", List.of(record(0, "before"), record(1, "retried"))), visibleStatement("late", List.of(record(0, "before"))))
                    .build());
            // --8<-- [end:compose-slot]

            var ids = composed.actorPlan().orElseThrow().ids().stream().map(ActionId::value).toList();
            assertThat(ids).containsExactly("#1", "#2", "#3", "#4", "early-read", "#5", "#6", "late-read", "#7");
            assertThat(composed.lineage()).contains(Lineage.extending(DefinitionDigest.of(entry).orElseThrow()));
            assertThat(composed.slots()).as("the base's declared contract stays").isEqualTo(entry.slots());
            assertThat(DefinitionDigest.of(composed)).isNotEqualTo(DefinitionDigest.of(entry));
            assertThat(kestrel.scenarios().preflight(managed(composed, target)).refusal()).isEmpty();

            // The neutrality fixture, positive case: the original runs and the composed one both pass every original obligation, so
            // the fault applied the same way and the retry identity did not change; and the composed run judged the inserted reads too.
            List<String> baseNames;
            try (var run = kestrel.scenarios().start(managed(entry.definition(), target))) {
                var result = run.await(Duration.ofMinutes(5));
                Kestrel.assertPassed(result.scenario());
                baseNames = assertionNames(result.scenario().outcome());
            }
            try (var run = kestrel.scenarios().start(managed(composed, target))) {
                var result = run.await(Duration.ofMinutes(5));
                Kestrel.assertPassed(result.scenario());
                assertThat(assertionNames(result.scenario().outcome())).as("every original obligation is still judged").containsAll(baseNames);
                assertThat(result.judgedEvidence()).isPresent();
                assertThat(run.provenance().lineage()).as("the original digest lineage is recorded").isEqualTo(composed.lineage());
                assertThat(run.provenance().revision()).as("never presented as the catalogue revision").isEmpty();
            }
        }
    }

    /**
     * The neutrality fixture of a catalogue revision's declared slots: the original and the composition (an independent read at every declared slot, judged by
     * the statement the extension carries) both pass, and every original obligation is still judged in the composed run. The negative control is the refusal of a
     * write at a declared slot and of a slot the revision does not declare.
     */
    private void exerciseDeclaredSlots(Catalogue.Reference reference, Arguments arguments, List<String> slotIds, List<Catalogue.ExpectedRecord> readable) throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            var entry = kestrel.catalogue().instantiate(reference, arguments);
            assertThat(entry.slots()).extracting(InsertionSlot::id).containsExactlyElementsOf(slotIds);
            assertThat(kestrel.catalogue().describe(reference).slots()).extracting(Catalogue.SlotDescriptor::id).containsExactlyElementsOf(slotIds);

            var extension = ScenarioExtension.named("with-readers");
            var statements = new ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
            for (var slot : slotIds) {
                extension.at(slot, visibleCheck(slot, readable));
                statements.add(visibleStatement(slot, readable));
            }
            var composed = kestrel.scenarios().compose(entry, extension.assertThat(statements.toArray(new studio.goodlabs.kafka.kestrel.domain.assertion.Assertion[0])).build());

            // The negative controls: a write at a declared slot is not covered by what the slot states, and an undeclared slot is not a slot.
            var write = new PlannedAction(ActionId.named("extra-write"), new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "extra")), 30_000));
            assertThatThrownBy(() -> kestrel.scenarios().compose(entry, ScenarioExtension.named("with-write").at(slotIds.get(0), write).build()))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(NOT_NEUTRAL);
            assertThatThrownBy(() -> kestrel.scenarios().compose(entry, ScenarioExtension.named("elsewhere").at("not-a-slot", visibleCheck("x", readable)).build()))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("slot 'not-a-slot' " + NOT_NEUTRAL);

            List<String> baseNames;
            try (var run = kestrel.scenarios().start(managed(entry.definition(), target))) {
                var result = run.await(Duration.ofMinutes(5));
                Kestrel.assertPassed(result.scenario());
                baseNames = assertionNames(result.scenario().outcome());
            }
            try (var run = kestrel.scenarios().start(managed(composed, target))) {
                var result = run.await(Duration.ofMinutes(5));
                Kestrel.assertPassed(result.scenario());
                assertThat(assertionNames(result.scenario().outcome())).as("every original obligation is still judged beside the inserted reads").containsAll(baseNames);
                assertThat(run.provenance().revision()).as("never presented as the catalogue revision").isEmpty();
            }
        }
    }

    @Test void theTransactionalRecoveryRevisionDeclaresSlotsWhoseNeutralityFixtureHolds() throws Exception {
        // The one record the writer sent is physically in the log, uncommitted until the end-transaction whose response is lost, from the first slot on.
        exerciseDeclaredSlots(new Catalogue.Reference("transaction.end-commit-response-loss", "6"), Arguments.of("topic", TOPIC),
                List.of("before-end-transaction", "before-final-reads"), List.of(record(0, "committed-once")));
    }

    @Test void theGroupRecoveryRevisionDeclaresASlotWhoseNeutralityFixtureHolds() throws Exception {
        // Partition 0 holds the first record of the churn scenario whatever the members do afterwards.
        exerciseDeclaredSlots(new Catalogue.Reference("consumer.cooperative-member-churn", "4"), Arguments.of("topic", TOPIC),
                List.of("after-group-recovery"), List.of(record(0, "pre-0")));
    }

    @Test void aReadInsertionAtASlotTheRevisionDoesNotDeclareIsRefusedEvenThoughItIsReadOnly() throws Exception {
        try (var registry = BackendRegistry.of(List.of());
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", TOPIC));
            var read = ScenarioExtension.named("with-visible-check").at("before-retry", visibleCheck("visible", List.of(record(0, "before"))))
                    .assertThat(visibleStatement("visible", List.of(record(0, "before")))).build();
            // The negative control: the effect filter alone would let it through (a read changes no log, offset, membership or topology).
            assertThatThrownBy(() -> kestrel.scenarios().compose(entry, read)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("slot 'before-retry' " + NOT_NEUTRAL).hasMessageContaining("after-retry");
            // A slot that leaves out what the read does does not cover it: another topic, a missing API key, a missing connection. A derivation
            // declares its own slot (by id, at an anchor it names) and an extension is then composed at it.
            var visible = ScenarioExtension.named("with-visible-check").at("slot-read", visibleCheck("visible", List.of(record(0, "before"))))
                    .assertThat(visibleStatement("visible", List.of(record(0, "before")))).build();
            for (var narrow : List.of(Footprint.requests(1, 2, 3).onTopics("payments").openingConnection(), Footprint.requests(1, 3).onTopics(TOPIC).openingConnection(),
                    Footprint.requests(1, 2, 3).onTopics(TOPIC))) {
                var authored = kestrel.scenarios().derive(Derivation.from(entry).renamed("narrow-slot").restateAll()
                        .declareSlot(InsertionSlot.before("slot-read", ActionRef.generated(7), narrow, "neutrality/lost-response-reader")).build());
                assertThatThrownBy(() -> kestrel.scenarios().compose(authored, visible)).hasMessageContaining(NOT_NEUTRAL);
            }
        }
    }

    @Test void aNonNeutralOrEffectfulChangeIsADerivedDefinitionWithLineage() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", TOPIC));
            var extraWrite = new PlannedAction(ActionId.named("extra-write"), new ActorWorkload.Produce("writer",
                    List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "extra")), 30_000));
            // The same change is refused as an extension and is a derivation: it changes what the experiment does.
            assertThatThrownBy(() -> kestrel.scenarios().compose(entry, ScenarioExtension.named("with-extra-write").at("before-close", extraWrite).build()))
                    .hasMessageContaining(NOT_NEUTRAL).hasMessageContaining("WRITES_LOG");

            // Restating every base assertion is a choice, and the derived experiment is judged on them as its own: the extra record
            // is exactly what the base's exact-log obligation did not expect, so a derivation that restates it fails. Nothing the original
            // established is inherited.
            var restatedAll = kestrel.scenarios().derive(Derivation.from(entry).renamed("lost-response-with-extra-write").restateAll()
                    .insertActions(ActionRef.generated(7), ScenarioExtension.Position.BEFORE, extraWrite).build());
            try (var run = kestrel.scenarios().start(managed(restatedAll, target))) {
                var outcome = run.await(Duration.ofMinutes(5)).scenario().outcome();
                assertThat(outcome).isInstanceOf(ScenarioOutcome.Failed.class);
                assertThat(((ScenarioOutcome.Failed) outcome).assertions()).filteredOn(a -> !a.passed()).extracting(AssertionResult::assertion)
                        .containsExactly("exact-log:records");
            }

            // A derivation that restates what still holds of the experiment it now is, and adds its own obligation, is judged on those.
            var derived = kestrel.scenarios().derive(Derivation.from(entry).renamed("lost-response-with-extra-write")
                    .restate("idempotent retry identity for retry-fault", "one append per acknowledged operation", "required actor reads")
                    .insertActions(ActionRef.generated(7), ScenarioExtension.Position.BEFORE, extraWrite).build());
            assertThat(derived.lineage()).contains(Lineage.derivedFrom(DefinitionDigest.of(entry).orElseThrow()));
            assertThat(derived.slots()).as("no slot is inherited").isEmpty();
            assertThat(DefinitionDigest.of(derived)).isNotEqualTo(DefinitionDigest.of(entry));
            try (var run = kestrel.scenarios().start(managed(derived, target))) {
                var result = run.await(Duration.ofMinutes(5));
                // It is a new experiment with its own verdict, judged on what it states and nothing it did not restate.
                Kestrel.assertPassed(result.scenario());
                assertThat(assertionNames(result.scenario().outcome())).as("the base's exact-log obligation was not restated, so it is not judged")
                        .doesNotContain("exact-log:records");
                assertThat(run.provenance().lineage().orElseThrow().kind()).isEqualTo(Lineage.Kind.DERIVATION);
                assertThat(run.provenance().revision()).as("never presented as the original exact definition").isEmpty();
                assertThat(run.provenance().definitionName()).isEqualTo("lost-response-with-extra-write");
            }
        }
    }

    @Test void aDerivedDefinitionThatDeclaresAnExtraTopicIsRunAsTheNewExperimentItIs() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", TOPIC));
            // A deliberately changed topology is a change of experiment, so it is a derivation (never an extension, which keeps the cluster):
            // the extra topic is declared, lineage records the base, and the new experiment is judged on what it restates.
            var derived = kestrel.scenarios().derive(Derivation.from(entry).renamed("lost-response-with-audit-topic").restateAll()
                    .withTopic(new TopicSpec("audit", 2)).build());
            assertThat(derived.scenario().cluster().topics()).extracting(TopicSpec::name).containsExactly(TOPIC, "audit");
            assertThat(derived.lineage()).contains(Lineage.derivedFrom(DefinitionDigest.of(entry).orElseThrow()));
            assertThat(DefinitionDigest.of(derived)).as("the topology is part of identity").isNotEqualTo(DefinitionDigest.of(entry));
            try (var run = kestrel.scenarios().start(managed(derived, target))) {
                var result = run.await(Duration.ofMinutes(5));
                Kestrel.assertPassed(result.scenario());
                assertThat(run.provenance().revision()).as("never presented as the original exact definition").isEmpty();
            }
        }
    }

    @Test void aGeneratedIdCompositeIsOneStableIdFormDefinition() throws Exception {
        try (var registry = BackendRegistry.of(List.of());
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", TOPIC));
            var extension = ScenarioExtension.named("with-visible-check").at("before-close", visibleCheck("visible", List.of(record(0, "before"))))
                    .assertThat(visibleStatement("visible", List.of(record(0, "before")))).build();
            var first = kestrel.scenarios().compose(entry, extension);
            var again = kestrel.scenarios().compose(entry, extension);
            assertThat(first).as("composing is deterministic").isEqualTo(again);
            assertThat(DefinitionDigest.of(first)).isEqualTo(DefinitionDigest.of(again)).isPresent();
            // The base's actions keep their literal ids beside the named one: a frozen composite, not a renumbering.
            assertThat(first.actorPlan().orElseThrow().ids().stream().map(ActionId::value).toList())
                    .containsExactly("#1", "#2", "#3", "#4", "#5", "#6", "visible-read", "#7");
            for (var original : entry.definition().actorPlan().orElseThrow().actions())
                assertThat(first.actorPlan().orElseThrow().resolve(new ActionRef(original.id()))).isEqualTo(original.action());
        }
    }
}
