// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActionEffects;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Derivation;
import studio.goodlabs.kafka.kestrel.domain.scenario.Effect;
import studio.goodlabs.kafka.kestrel.domain.scenario.Footprint;
import studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot;
import studio.goodlabs.kafka.kestrel.domain.scenario.Lineage;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import org.junit.jupiter.api.Tag;

/**
 * Composition of a definition (consolidation design 5.5, algebra R10, #525 S6). The base is the catalogue's lost-response experiment,
 * whose plan is {@code #1 Open, #2 Produce, #3 Checkpoint baseline, #4 Produce, #5 Checkpoint retried, #6 Readback, #7 Close} and whose
 * fault selector matches Produce requests of {@code orders}.
 */
@Tag("slice:S6")
class ScenarioCompositionTest {
    private static final String DIGEST = "sha-256:" + "a".repeat(64);
    private static final TopicPartition PARTITION = new TopicPartition("orders", 0);
    private static final String REFUSED = "cannot be established as experiment-neutral for this definition; use a derived definition";

    private static PortableScenario registered() {
        return Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders")).definition();
    }

    /** The registered recipe with the slots its revision declares removed, so the cases below declare exactly the slot they exercise. */
    private static PortableScenario catalogue() {
        var registered = registered();
        return new PortableScenario(registered.scenario(), registered.workload(), List.of(), Optional.empty());
    }

    /** The id the cases below give a slot declared before or after a generated action of the plan. */
    private static String slotId(ActionRef anchor, ScenarioExtension.Position position) {
        var value = anchor.id().value();
        return position.name().toLowerCase(java.util.Locale.ROOT) + "-slot-" + (value.startsWith("#") ? value.substring(1) : value);
    }

    private static final Footprint READER = Footprint.requests(1, 2, 3).onTopics("orders").openingConnection();

    /** The base as its author may revise it: the same experiment with an insertion slot declared before the writer closes. */
    private static PortableScenario withSlots(PortableScenario base, InsertionSlot... slots) {
        return new PortableScenario(base.scenario(), base.workload(), List.of(slots), Optional.empty());
    }

    private static PortableScenario slotted() {
        return withSlots(catalogue(), InsertionSlot.before("before-slot-7", ActionRef.generated(7), READER, "neutrality/lost-response-reader"));
    }

    private static Catalogue.ExpectedRecord record(long offset, String value) { return new Catalogue.ExpectedRecord(0, offset, null, value); }

    /** A reusable, parameterised fragment: an independent read of what must be visible, named by its prefix. */
    private static ScenarioExtension.SlotInsertion visibleCheck(String prefix, ActionRef anchor, ScenarioExtension.Position position,
            List<Catalogue.ExpectedRecord> expected) {
        var insertion = new ScenarioExtension.SlotInsertion(slotId(anchor, position),
                List.of(new PlannedAction(ActionId.named(prefix + "-read"), new ActorWorkload.Readback(ActorWorkload.ReadExtent.of(expected)))));
        STATEMENTS.put(insertion, stating(prefix, expected));
        return insertion;
    }

    private static final java.util.Map<ScenarioExtension.SlotInsertion, studio.goodlabs.kafka.kestrel.domain.assertion.Assertion> STATEMENTS = new java.util.IdentityHashMap<>();

    /** What an inserted read must return is stated by the extension's assertions, like any read: the request holds none of it (#525, S21). */
    private static studio.goodlabs.kafka.kestrel.domain.assertion.Assertion stating(String prefix, List<Catalogue.ExpectedRecord> expected) {
        var plan = new studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder();
        plan.operation(prefix + "-read", new ActorWorkload.Readback(ActorWorkload.ReadExtent.of(expected)))
                .expecting(studio.goodlabs.kafka.kestrel.domain.scenario.Expect.readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED, expected));
        return plan.assertions("orders").reads().orElseThrow();
    }


    private static ScenarioExtension insert(ScenarioExtension.SlotInsertion... insertions) {
        var statements = new ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        for (var insertion : insertions) if (STATEMENTS.containsKey(insertion)) statements.add(STATEMENTS.get(insertion));
        return new ScenarioExtension("with-visible-check", List.of(), List.of(insertions), statements);
    }

    private static Step.Witness witness(String name) {
        return new Step.Witness(name, new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)), ConsistencyGuarantee.AT_LEAST_FRONTIER),
                Step.WitnessTiming.WHEN_REACHED);
    }

    private static String refusal(Runnable composition) {
        return assertThrows(IllegalArgumentException.class, composition::run).getMessage();
    }

    // ---- the base, as the tests read it --------------------------------------------------------------------------------------------

    @Test void theCataloguePlanIsGeneratedIdsAndTheFaultMatchesProduceOnly() {
        var plan = catalogue().actorPlan().orElseThrow();
        assertEquals(List.of("#1", "#2", "#3", "#4", "#5", "#6", "#7"), plan.ids().stream().map(ActionId::value).toList());
        assertInstanceOf(ActorWorkload.Readback.class, plan.resolve(ActionRef.generated(6)));
        assertInstanceOf(ActorWorkload.Close.class, plan.resolve(ActionRef.generated(7)));
    }

    // ---- named catalogue extension points (owner holistic API review, 2026-12-14, decision 1) -----------------------------------------

    @Test void theRegisteredRevisionDeclaresDescriptivelyNamedSlotsAndTheDescriptorListsThem() {
        var entry = Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders"));
        assertEquals(List.of("after-retry", "before-close"), entry.slots().stream().map(InsertionSlot::id).toList());
        var descriptor = Catalogue.describe(new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5"));
        assertEquals(List.of("after-retry", "before-close"), descriptor.slots().stream().map(Catalogue.SlotDescriptor::id).toList());
        assertTrue(descriptor.slots().stream().allMatch(s -> s.fixture().startsWith("neutrality/")), "each slot names the fixture that exercises it");
        assertTrue(Catalogue.descriptors().stream().filter(d -> d.reference().id().equals("produce.held-head-pipeline")).allMatch(d -> d.slots().isEmpty()),
                "a revision that declares none lists none");
    }

    @Test void aConsumerInsertsAtANamedSlotWithoutNamingAnyActionIdentityOfTheRecipe() {
        var entry = Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders"));
        var expected = List.of(record(0, "before"), record(1, "retried"));
        var read = new PlannedAction(ActionId.named("diagnostic-read"), new ActorWorkload.Readback(ActorWorkload.ReadExtent.of(expected)));
        var statement = stating("diagnostic", expected);
        var extension = ScenarioExtension.named("lost-response-with-diagnostic").at("after-retry", read).assertThat(statement).build();
        var out = ScenarioComposition.extend(entry.definition(), extension, DIGEST);
        assertEquals(List.of("#1", "#2", "#3", "#4", "diagnostic-read", "#5", "#6", "#7"), out.actorPlan().orElseThrow().ids().stream().map(ActionId::value).toList(),
                "the read sits where the slot says and nothing of the recipe is renumbered");
        assertEquals(entry.slots(), out.slots(), "the slots stay the base's declared contract");
    }

    @Test void anUnknownSlotIsRefusedNamingTheOnesTheDefinitionDeclares() {
        var entry = Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders"));
        var read = new PlannedAction(ActionId.named("diagnostic-read"), new ActorWorkload.Readback(ActorWorkload.ReadExtent.of(List.of(record(0, "before")))));
        var message = refusal(() -> ScenarioComposition.extend(entry.definition(), ScenarioExtension.named("x").at("before-retry", read).build(), DIGEST));
        assertTrue(message.contains("slot 'before-retry' " + REFUSED) && message.contains("after-retry") && message.contains("before-close"), message);
    }

    @Test void aSlotCoversOnlyWhatItsFootprintStatesSoAnInterferingInsertionAtANamedSlotIsRefused() {
        var entry = Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders"));
        var extraWrite = new PlannedAction(ActionId.named("extra-write"), new ActorWorkload.Produce("writer",
                List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "extra")), 1000));
        var message = refusal(() -> ScenarioComposition.extend(entry.definition(), ScenarioExtension.named("x").at("after-retry", extraWrite).build(), DIGEST));
        assertTrue(message.contains(REFUSED) && message.contains("WRITES_LOG"), message);
        var waits = new PlannedAction(ActionId.named("settle"), new ActorWorkload.WaitInterval(200));
        assertTrue(refusal(() -> ScenarioComposition.extend(entry.definition(), ScenarioExtension.named("x").at("before-close", waits).build(), DIGEST)).contains(REFUSED),
                "time is not covered by a reader slot");
    }

    @Test void aSlotIdIsDescriptiveAndUniqueWithinADefinition() {
        for (var bad : List.of("", "Before-Retry", "before_retry", "-lead", "trail-", "double--hyphen", "#7", "7th"))
            assertThrows(IllegalArgumentException.class, () -> InsertionSlot.before(bad, ActionRef.generated(7), READER, "neutrality/x"), "'" + bad + "'");
        var one = InsertionSlot.before("before-close", ActionRef.generated(7), READER, "neutrality/x");
        var other = InsertionSlot.before("before-close", ActionRef.generated(6), READER, "neutrality/x");
        assertTrue(refusal(() -> withSlots(catalogue(), one, other)).contains("declared twice"));
    }

    // ---- 2. a derivation may declare additional cluster topics (decision 12) --------------------------------------------------------------

    @Test void aDerivationAddsTopicsToTheClusterAndNeverRedefinesOne() {
        var base = catalogue();
        var derivation = Derivation.from(base).renamed("lost-response-with-audit-topic").restateAll()
                .withTopic(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("audit", 3)).build();
        var out = ScenarioComposition.derive(derivation, DIGEST);
        assertEquals(List.of("orders", "audit"), out.scenario().cluster().topics().stream().map(t -> t.name()).toList(), "the base's topics first, then the declared ones");
        assertEquals(3, out.scenario().cluster().topics().get(1).partitions());
        assertEquals(base.scenario().cluster().topics().size(), 1, "the base was never edited");
        assertEquals(Optional.of(Lineage.derivedFrom(DIGEST)), out.lineage());
        assertTrue(refusal(() -> ScenarioComposition.derive(Derivation.from(base).renamed("again").restateAll()
                .withTopic(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("orders", 2)).build(), DIGEST)).contains("never redefines"));
        assertTrue(refusal(() -> ScenarioComposition.derive(Derivation.from(base).renamed("twice").restateAll()
                .withTopic(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("audit", 1))
                .withTopic(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("audit", 2)).build(), DIGEST)).contains("declared twice"));
    }

    // ---- 1. additive extension: the original obligations and execution contract stay intact -----------------------------------------

    @Test void anExtensionThatOnlyAddsAnAssertionNeedsNoSlotAndKeepsTheBaseWhole() {
        var base = catalogue();
        var extra = new StateInvariantOracle("consumer expects two records", List.of(new StateInvariant.EndOffset("retry", PARTITION, Comparison.EXACTLY, 2)));
        var out = ScenarioComposition.extend(base, new ScenarioExtension("with-obligation", List.of(), List.of(), List.of(extra)), DIGEST);

        assertEquals(base.scenario().steps(), out.scenario().steps(), "every base step, in order");
        assertEquals(base.scenario().assertions(), out.scenario().assertions().subList(0, base.scenario().assertions().size()), "every base obligation, first, unweakened");
        assertEquals(extra, out.scenario().assertions().get(out.scenario().assertions().size() - 1));
        assertEquals(base.actorPlan(), out.actorPlan(), "the plan is untouched");
        assertEquals(Optional.of(Lineage.extending(DIGEST)), out.lineage(), "the base digest is recorded");
        assertEquals("with-obligation", out.scenario().name());
        assertNotEquals(base.scenario().name(), out.scenario().name(), "its own identity, never the base's");
    }

    @Test void anInsertionAtADeclaredSlotIsAcceptedAndEveryReferenceStillResolves() {
        var base = slotted();
        var inserted = visibleCheck("visible", ActionRef.generated(7), ScenarioExtension.Position.BEFORE, List.of(record(0, "before"), record(1, "retried")));
        var out = ScenarioComposition.extend(base, insert(inserted), DIGEST);

        var ids = out.actorPlan().orElseThrow().ids().stream().map(ActionId::value).toList();
        assertEquals(List.of("#1", "#2", "#3", "#4", "#5", "#6", "visible-read", "#7"), ids, "the new action sits before #7 and nothing is renumbered");
        for (var original : base.actorPlan().orElseThrow().actions()) {
            assertEquals(original.action(), out.actorPlan().orElseThrow().resolve(new ActionRef(original.id())), original.id() + " is the action it was");
        }
        // The original obligations are all still judged: every non-plan-derived assertion is unchanged and in place.
        for (int i = 0; i < base.scenario().assertions().size(); i++) {
            var was = base.scenario().assertions().get(i);
            var is = out.scenario().assertions().get(i);
            if (was instanceof ActorReadOracle before) {
                var after = assertInstanceOf(ActorReadOracle.class, is);
                assertTrue(after.reads().containsAll(before.reads()), "what the base states its reads return stays: " + after.reads());
                assertEquals(before.reads().size() + 1, after.reads().size(), "and the extension's statement of the inserted read joins it");
            } else assertEquals(was, is, was.name());
        }
        var statement = out.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).findFirst().orElseThrow();
        assertTrue(statement.references().contains(ActionRef.of("visible-read")), "the inserted read is judged by what the extension states, in the base's one required-reads assertion");
        assertEquals(base.scenario().steps(), out.scenario().steps());
        assertEquals(base.slots(), out.slots(), "the slot is the base's declared contract and stays");
        assertEquals(Optional.of(Lineage.extending(DIGEST)), out.lineage());
        assertEquals(List.of("#1", "#2", "#3", "#4", "#5", "#6", "#7"), base.actorPlan().orElseThrow().ids().stream().map(ActionId::value).toList(), "the base was never edited");
    }

    @Test void aReusableFragmentIsReusedWithDifferentParametersAndKeepsValidIdentitiesAndEvidenceReferences() {
        var slots = withSlots(catalogue(),
                InsertionSlot.before("before-slot-5", ActionRef.generated(5), READER, "neutrality/lost-response-reader"),
                InsertionSlot.before("before-slot-7", ActionRef.generated(7), READER, "neutrality/lost-response-reader"));
        var early = visibleCheck("early", ActionRef.generated(5), ScenarioExtension.Position.BEFORE, List.of(record(0, "before"), record(1, "retried")));
        var late = visibleCheck("late", ActionRef.generated(7), ScenarioExtension.Position.BEFORE, List.of(record(0, "before")));
        var out = ScenarioComposition.extend(slots, insert(early, late), DIGEST);

        var plan = out.actorPlan().orElseThrow();
        assertEquals(List.of("#1", "#2", "#3", "#4", "early-read", "#5", "#6", "late-read", "#7"), plan.ids().stream().map(ActionId::value).toList());
        var reads = out.scenario().assertions().stream().filter(ActorReadOracle.class::isInstance).map(ActorReadOracle.class::cast).toList();
        var judged = reads.stream().flatMap(r -> r.references().stream()).map(ActionRef::toString).toList();
        assertTrue(judged.containsAll(List.of("#6", "early-read", "late-read")), "each use has its own evidence reference: " + judged);
        assertEquals(3, reads.stream().mapToInt(r -> r.reads().size()).sum());
        // The same fragment twice under one prefix is two actions with one name: refused, so no verdict can be ambiguous.
        var again = visibleCheck("early", ActionRef.generated(7), ScenarioExtension.Position.BEFORE, List.of(record(0, "before")));
        assertTrue(refusal(() -> ScenarioComposition.extend(slots, insert(early, again), DIGEST)).contains("already an action of the plan"));
    }

    // ---- 3. noninterference: READ_ONLY is not enough, and each kind of interference has a negative control ---------------------------

    @Test void aReadInsertionWithoutASlotIsRefusedEvenThoughItIsReadOnly() {
        var read = new ActorWorkload.Readback(List.of(new ActorWorkload.ReadExtent(0, 1)));
        assertEquals(Effect.READ_ONLY, ActionEffects.classify(read, "orders").effect(), "the effect filter alone would let it through");
        var message = refusal(() -> ScenarioComposition.extend(catalogue(),
                insert(visibleCheck("visible", ActionRef.generated(7), ScenarioExtension.Position.BEFORE, List.of(record(0, "before")))), DIGEST));
        assertTrue(message.contains("slot 'before-slot-7' " + REFUSED), message);
    }

    @Test void anEffectfulInsertionIsRefusedEvenUnderACoveringSlot() {
        var produce = new ScenarioExtension.SlotInsertion("before-slot-7",
                List.of(new PlannedAction(ActionId.named("extra-write"), new ActorWorkload.Produce("writer",
                        List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "extra")), 1000))));
        var message = refusal(() -> ScenarioComposition.extend(slotted(), insert(produce), DIGEST));
        assertTrue(message.contains(REFUSED) && message.contains("WRITES_LOG"), message);
        var open = new ScenarioExtension.SlotInsertion("before-slot-7",
                List.of(new PlannedAction(ActionId.named("another-client"), new ActorWorkload.Open("writer"))));
        assertTrue(refusal(() -> ScenarioComposition.extend(slotted(), insert(open), DIGEST)).contains("CONNECTION"));
    }

    private void refusedUnder(InsertionSlot slot, ScenarioExtension.SlotInsertion insertion, String why) {
        var message = refusal(() -> ScenarioComposition.extend(withSlots(catalogue(), slot), insert(insertion), DIGEST));
        assertTrue(message.contains(REFUSED), why + ": " + message);
    }

    @Test void everyKindOfInterferenceHasANegativeControl() {
        var read = visibleCheck("visible", ActionRef.generated(7), ScenarioExtension.Position.BEFORE, List.of(record(0, "before")));
        String fixture = "neutrality/lost-response-reader";
        // consuming a one-shot fault or changing request counts: a request kind the slot does not state
        refusedUnder(InsertionSlot.before("before-slot-7", ActionRef.generated(7), Footprint.requests(1, 3).onTopics("orders").openingConnection(), fixture), read, "an API key the slot lacks");
        // the slot states another topic
        refusedUnder(InsertionSlot.before("before-slot-7", ActionRef.generated(7), Footprint.requests(1, 2, 3).onTopics("payments").openingConnection(), fixture), read, "a topic the slot lacks");
        // connection attribution: the read opens a connection the slot does not state
        refusedUnder(InsertionSlot.before("before-slot-7", ActionRef.generated(7), Footprint.requests(1, 2, 3).onTopics("orders"), fixture), read, "a connection the slot lacks");
        // advancing client state: an action that uses an existing actor's client, under a slot that does not state it
        var usesClient = new ScenarioExtension.SlotInsertion("before-slot-7",
                List.of(new PlannedAction(ActionId.named("probe"), new ActorWorkload.ProbeApiVersions("writer", List.of(18), 1000))));
        refusedUnder(InsertionSlot.before("before-slot-7", ActionRef.generated(7), Footprint.requests(18), fixture), usesClient, "an existing client the slot lacks");
        // recovery and absence windows: time the slot does not state (WaitInterval is NONE yet changes timing)
        var waits = new ScenarioExtension.SlotInsertion("before-slot-7",
                List.of(new PlannedAction(ActionId.named("settle"), new ActorWorkload.WaitInterval(200))));
        refusedUnder(InsertionSlot.before("before-slot-7", ActionRef.generated(7), READER, fixture), waits, "time the slot lacks");
        // the slot is declared elsewhere: another anchor, or the other side of the same anchor
        refusedUnder(InsertionSlot.before("before-slot-6", ActionRef.generated(6), READER, fixture), read, "another anchor");
        refusedUnder(InsertionSlot.after("after-slot-7", ActionRef.generated(7), READER, fixture), read, "the other side of the anchor");
        // an unclassified action fails closed
        var metadata = new ScenarioExtension.SlotInsertion("before-slot-7",
                List.of(new PlannedAction(ActionId.named("refresh"), new ActorWorkload.Metadata("writer"))));
        assertTrue(refusal(() -> ScenarioComposition.extend(slotted(), insert(metadata), DIGEST)).contains(REFUSED));
    }

    @Test void aSlotThatCoversTimeIsStillRefusedForAPlanThatMeasuresABoundedWindow() {
        var pipeline = Catalogue.list().stream().filter(e -> e.id().equals("produce.held-head-pipeline")).findFirst().orElseThrow().definition();
        var plan = pipeline.actorPlan().orElseThrow();
        assertTrue(plan.operations().stream().anyMatch(ActorWorkload.NoAcks.class::isInstance), "the plan has an absence window");
        var anchor = new ActionRef(plan.ids().get(0));
        var time = InsertionSlot.before("before-first", anchor, Footprint.EMPTY.consumingTime(), "neutrality/none");
        assertTrue(refusal(() -> withSlots(pipeline, time)).contains("bounded window"));
    }

    // ---- inserted steps follow the same rule (C5) ----------------------------------------------------------------------------------------

    private ScenarioExtension at(String checkpoint, boolean intervention, Step... steps) {
        return new ScenarioExtension("with-step", List.of(new ScenarioExtension.Checkpoint(CheckpointRef.of(checkpoint), List.of(steps), intervention)), List.of(), List.of());
    }

    @Test void aWitnessStepNeedsASlotAtItsCheckpointAndIsOtherwiseADerivedDefinition() {
        var message = refusal(() -> ScenarioComposition.extend(catalogue(), at("baseline", false, witness("consumer-check")), DIGEST));
        assertTrue(message.contains("step Witness at checkpoint 'baseline' " + REFUSED), message);

        var covering = Footprint.requests(1, 2, 3).onTopics("orders").openingConnection();
        var slot = InsertionSlot.atCheckpoint("at-baseline", CheckpointRef.of("baseline"), covering, "neutrality/lost-response-witness");
        var out = ScenarioComposition.extend(withSlots(catalogue(), slot), at("baseline", false, witness("consumer-check")), DIGEST);
        assertEquals("consumer-check", ((Step.Witness) out.scenario().steps().get(out.scenario().steps().indexOf(new Step.ResumeWorkload("baseline")) - 1)).name());
        // the same slot at another checkpoint does not cover this one
        var elsewhere = InsertionSlot.atCheckpoint("at-retried", CheckpointRef.of("retried"), covering, "neutrality/lost-response-witness");
        assertTrue(refusal(() -> ScenarioComposition.extend(withSlots(catalogue(), elsewhere), at("baseline", false, witness("x")), DIGEST)).contains(REFUSED));
        // a witness of another topic than the slot states is not covered
        var narrow = InsertionSlot.atCheckpoint("at-baseline", CheckpointRef.of("baseline"), Footprint.requests(1, 2, 3).onTopics("payments").openingConnection(), "neutrality/x");
        assertTrue(refusal(() -> ScenarioComposition.extend(withSlots(catalogue(), narrow), at("baseline", false, witness("x")), DIGEST)).contains(REFUSED));
    }

    @Test void aFaultAMutationAndAProductInterventionAreNeverInsertedByAnExtension() {
        var slot = InsertionSlot.atCheckpoint("at-baseline", CheckpointRef.of("baseline"), Footprint.requests(1, 2, 3).onTopics("orders").openingConnection().consumingTime(), "neutrality/x");
        var base = withSlots(catalogue(), slot);
        var disarm = new Step.DisarmFault(new RuleId("retry-fault"));
        assertTrue(refusal(() -> ScenarioComposition.extend(base, at("baseline", false, disarm), DIGEST)).contains("OTHER"));
        var mutate = new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader(PARTITION, new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(0)));
        assertTrue(refusal(() -> ScenarioComposition.extend(base, at("baseline", false, mutate), DIGEST)).contains(REFUSED));
        var intervention = refusal(() -> ScenarioComposition.extend(base, at("baseline", true), DIGEST));
        assertTrue(intervention.contains("product intervention") && intervention.contains(REFUSED), intervention);
    }

    @Test void aWaitStepConsumesTimeSoItIsCoveredOnlyByASlotThatStatesTime() {
        var cluster = new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification(1,
                List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("orders", 1)), studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget.of(3, 7));
        var scenario = new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario("paused", cluster, Set.of(),
                List.of(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("pause"), new Step.ResumeWorkload("pause"), new Step.AwaitWorkload()),
                List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1)), java.time.Duration.ofSeconds(30));
        var untyped = new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.Untyped();
        var wait = new Step.Repeat("settle", 2, List.of(witness("again")), Optional.empty());
        var withoutTime = new PortableScenario(scenario, untyped, List.of(InsertionSlot.atCheckpoint("at-pause", CheckpointRef.of("pause"), READER, "neutrality/x")), Optional.empty());
        assertTrue(refusal(() -> ScenarioComposition.extend(withoutTime, at("pause", false, wait), DIGEST)).contains(REFUSED));
        var withTime = new PortableScenario(scenario, untyped, List.of(InsertionSlot.atCheckpoint("at-pause", CheckpointRef.of("pause"), READER.consumingTime(), "neutrality/x")), Optional.empty());
        assertEquals(Optional.of(Lineage.extending(DIGEST)), ScenarioComposition.extend(withTime, at("pause", false, wait), DIGEST).lineage());
    }

    // ---- the slot is a declaration that must not contradict the definition -------------------------------------------------------------

    @Test void aSlotThatCoversWhatAFaultSelectorMatchesIsRefusedWhenItIsDeclared() {
        var overProduce = InsertionSlot.before("before-slot-7", ActionRef.generated(7), Footprint.requests(0, 1).onTopics("orders").openingConnection(), "neutrality/x");
        assertTrue(refusal(() -> withSlots(catalogue(), overProduce)).contains("fault selector"));
        var anyTopic = InsertionSlot.before("before-slot-7", ActionRef.generated(7), Footprint.requests(0).onTopics(Footprint.ANY_TOPIC), "neutrality/x");
        assertTrue(refusal(() -> withSlots(catalogue(), anyTopic)).contains("fault selector"));
        // a slot over another API key, or another topic, is fine
        withSlots(catalogue(), InsertionSlot.before("before-slot-7", ActionRef.generated(7), Footprint.requests(0).onTopics("payments"), "neutrality/x"));
    }

    @Test void aSlotNeedsAnAnchorThatExistsAndIsDeclaredOnce() {
        assertTrue(refusal(() -> withSlots(catalogue(), InsertionSlot.before("before-nowhere", ActionRef.of("nowhere"), READER, "neutrality/x"))).contains("not an action"));
        assertTrue(refusal(() -> withSlots(catalogue(), InsertionSlot.atCheckpoint("at-no-such-pause", CheckpointRef.of("no-such-pause"), READER, "neutrality/x"))).contains("not a pause"));
        var one = InsertionSlot.before("before-slot-7", ActionRef.generated(7), READER, "neutrality/x");
        assertTrue(refusal(() -> withSlots(catalogue(), one, InsertionSlot.before("before-slot-7", ActionRef.generated(7), Footprint.requests(1).onTopics("orders"), "neutrality/y"))).contains("twice"));
        assertThrows(IllegalArgumentException.class, () -> InsertionSlot.before("before-slot-7", ActionRef.generated(7), READER, " "), "a slot names the fixture that supports it");
    }

    // ---- structural rules ----------------------------------------------------------------------------------------------------------------

    @Test void anInsertionNeedsAnExistingAnchorANamedUniqueIdAndNeverAddsACheckpoint() {
        var base = slotted();
        var missing = visibleCheck("visible", ActionRef.of("nowhere"), ScenarioExtension.Position.BEFORE, List.of(record(0, "before")));
        assertTrue(refusal(() -> ScenarioComposition.extend(base, insert(missing), DIGEST)).contains("slot 'before-slot-nowhere' " + REFUSED), "a slot the definition does not declare");
        var generatedId = new ScenarioExtension.SlotInsertion("before-slot-7",
                List.of(new PlannedAction(ActionId.generated(9), new ActorWorkload.Readback(List.of(new ActorWorkload.ReadExtent(0, 1))))));
        assertTrue(refusal(() -> ScenarioComposition.extend(base, insert(generatedId), DIGEST)).contains("generated id"));
        var clash = new ScenarioExtension.SlotInsertion("before-slot-7",
                List.of(new PlannedAction(ActionId.generated(3), new ActorWorkload.Readback(List.of(new ActorWorkload.ReadExtent(0, 1))))));
        assertTrue(refusal(() -> ScenarioComposition.extend(base, insert(clash), DIGEST)).contains("generated id"));
        var checkpoint = new ScenarioExtension.SlotInsertion("before-slot-7",
                List.of(new PlannedAction(ActionId.named("pause"), new ActorWorkload.Checkpoint("extra"))));
        assertTrue(refusal(() -> ScenarioComposition.extend(base, insert(checkpoint), DIGEST)).contains("synchronization"));
        var twice = visibleCheck("visible", ActionRef.generated(7), ScenarioExtension.Position.BEFORE, List.of(record(0, "before")));
        assertTrue(refusal(() -> ScenarioComposition.extend(base, insert(twice, visibleCheck("other", ActionRef.generated(7), ScenarioExtension.Position.BEFORE,
                List.of(record(0, "before")))), DIGEST)).contains("ambiguous"));
    }

    @Test void aRefusalIsAtomicAndTheBaseIsNeverEdited() {
        var base = catalogue();
        var before = new ArrayList<>(base.actorPlan().orElseThrow().actions());
        var assertions = new ArrayList<Assertion>(base.scenario().assertions());
        assertThrows(IllegalArgumentException.class, () -> ScenarioComposition.extend(base,
                insert(visibleCheck("visible", ActionRef.generated(7), ScenarioExtension.Position.BEFORE, List.of(record(0, "before")))), DIGEST));
        assertEquals(before, base.actorPlan().orElseThrow().actions());
        assertEquals(assertions, base.scenario().assertions());
    }

    // ---- 4. a deliberate behavioural change is a derived definition with lineage, never an inherited guarantee --------------------------

    @Test void aNonNeutralChangeIsADerivedDefinitionWithRecordedLineageAndNoInheritedPromise() {
        var base = slotted();
        var extra = new PlannedAction(ActionId.named("extra-write"), new ActorWorkload.Produce("writer",
                List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "extra")), 1000));
        var mine = new StateInvariantOracle("two records or more", List.of(new StateInvariant.EndOffset("retry", PARTITION, Comparison.EXACTLY, 2)));
        var restated = base.scenario().assertions().stream().filter(a -> a.name().startsWith("idempotent retry identity")).findFirst().orElseThrow();
        var dropped = base.scenario().assertions().stream().filter(a -> a.name().equals("one append per acknowledged operation")).findFirst().orElseThrow();
        var derivation = Derivation.from(base).renamed("lost-response-with-extra-write")
                .insertActions(ActionRef.generated(7), ScenarioExtension.Position.BEFORE, extra).assertThat(mine).restate(restated.name())
                // the derived plan still reads what the base reads, so the derivation states what the read must return: it is never derived
                .restate("required actor reads").build();
        var out = ScenarioComposition.derive(derivation, DIGEST);

        assertEquals(Optional.of(Lineage.derivedFrom(DIGEST)), out.lineage(), "lineage records the base and that nothing is inherited");
        assertEquals(Lineage.Kind.DERIVATION, out.lineage().orElseThrow().kind());
        assertEquals("lost-response-with-extra-write", out.scenario().name());
        assertTrue(out.slots().isEmpty(), "the base's slot is a contract about the base, not inherited");
        var names = out.scenario().assertions().stream().map(Assertion::name).toList();
        assertTrue(names.contains(mine.name()), "its own obligation");
        assertTrue(names.contains(restated.name()), "restated by name, so judged as its own");
        assertFalse(names.contains(dropped.name()), "a base assertion not restated is not inherited: " + names);
        assertTrue(out.actorPlan().orElseThrow().ids().contains(ActionId.named("extra-write")));
    }

    @Test void anInsertedSendIsJudgedToo_andTheOutcomesTheBaseStatesAreKeptInTheirOrder() {
        var base = slotted();
        var extra = new PlannedAction(ActionId.named("extra-write"), new ActorWorkload.Produce("writer",
                List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "extra")), 1000));
        var judged = base.scenario().assertions().stream().filter(studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.class::isInstance)
                .map(studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.class::cast).findFirst().orElseThrow();
        var mine = new StateInvariantOracle("two records or more", List.of(new StateInvariant.EndOffset("retry", PARTITION, Comparison.EXACTLY, 2)));
        var derivation = Derivation.from(base).renamed("with-extra-write").insertActions(ActionRef.generated(7), ScenarioExtension.Position.BEFORE, extra)
                .assertThat(mine).restate(judged.name()).restate("required actor reads").build();
        var out = ScenarioComposition.derive(derivation, DIGEST);
        var composed = out.scenario().assertions().stream().filter(studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.class::isInstance)
                .map(studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.class::cast).toList();
        assertEquals(1, composed.size());
        var operations = composed.get(0).operations();
        assertEquals(judged.operations(), operations.subList(0, judged.operations().size()), "what the base states stays, in its order");
        assertEquals(List.of(new ActionRef(ActionId.named("extra-write"))), operations.subList(judged.operations().size(), operations.size()).stream().map(e -> e.action()).toList(),
                "the inserted send is judged");
        assertEquals(studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome.ACKNOWLEDGED, operations.get(operations.size() - 1).outcome());
    }

    @Test void aDerivationMustBeRenamedAndOnlyRestatesAssertionsTheBaseHas() {
        var base = catalogue();
        var same = Derivation.from(base).renamed(base.scenario().name()).restateAll().build();
        assertTrue(refusal(() -> ScenarioComposition.derive(same, DIGEST)).contains("name of its own"));
        assertThrows(IllegalArgumentException.class, () -> Derivation.from(base).renamed(" ").build());
        var unknown = Derivation.from(base).renamed("derived").restate("no such assertion").build();
        assertTrue(refusal(() -> ScenarioComposition.derive(unknown, DIGEST)).contains("cannot be restated"));
        var nothing = Derivation.from(base).renamed("derived").build();
        assertTrue(refusal(() -> ScenarioComposition.derive(nothing, DIGEST)).contains("states its own obligations"));
        var all = ScenarioComposition.derive(Derivation.from(base).renamed("derived").restateAll().build(), DIGEST);
        assertEquals(base.scenario().assertions(), all.scenario().assertions(), "restating all is explicit and complete");
        assertEquals(base.actorPlan(), all.actorPlan());
    }

    @Test void aDerivationMayDeclareItsOwnSlotAndAProductInterventionAndAFault() {
        var base = catalogue();
        var slot = InsertionSlot.before("before-slot-7", ActionRef.generated(7), READER, "neutrality/lost-response-reader");
        var out = ScenarioComposition.derive(Derivation.from(base).renamed("lost-response-with-slot").restateAll().declareSlot(slot)
                .atCheckpoint("baseline", true, new Step.DisarmFault(new RuleId("retry-fault"))).build(), DIGEST);
        assertEquals(List.of(slot), out.slots());
        assertEquals(List.of("baseline"), out.actorPlan().orElseThrow().interventionCheckpoints());
        // and an extension of that authored revision may now use the slot it declares
        var extended = ScenarioComposition.extend(out, insert(visibleCheck("visible", ActionRef.generated(7), ScenarioExtension.Position.BEFORE,
                List.of(record(0, "before")))), "sha-256:" + "b".repeat(64));
        assertEquals(Lineage.extending("sha-256:" + "b".repeat(64)), extended.lineage().orElseThrow());
    }

    @Test void theLineageNamesABaseByAFullDigestOnly() {
        assertThrows(IllegalArgumentException.class, () -> Lineage.extending("not a digest"));
        assertThrows(IllegalArgumentException.class, () -> Lineage.derivedFrom("sha-256:abc"));
    }
}
