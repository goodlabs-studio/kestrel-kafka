// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * S7c: every legacy phase recipe has a typed actor-plan successor, and the successor carries every obligation of the recipe it replaces (consolidation
 * design 8.4). The inventory is derived from the registry; nothing here lists the recipes. The comparison is of obligations (the assertions, the
 * faults, mutations and witnesses of the steps, the records written, the client readbacks, the checkpoints), never of the way they are carried out.
 */
class PhaseSuccessorTest {
    private static List<Catalogue.Descriptor> legacy() {
        return Catalogue.descriptors().stream().filter(d -> d.workloadForm() == Catalogue.WorkloadForm.LEGACY_PHASES).toList();
    }

    private static Catalogue.Entry entry(Catalogue.Reference reference) {
        return Catalogue.instantiate(reference.id(), reference.revision(), Map.of());
    }

    private static List<Action> actions(Catalogue.Entry typed) { return typed.actorWorkload().orElseThrow().operations(); }

    @Test void everyLegacyPhaseRevisionHasARegisteredTypedSuccessorOfTheSameRecipe() {
        assertFalse(legacy().isEmpty(), "the inventory is derived from the registry: there are legacy phase recipes to migrate");
        for (var d : legacy()) {
            var successor = Catalogue.successorOf(d.reference()).orElseThrow(() -> new AssertionError("legacy phase recipe with no successor: " + d.reference()));
            assertEquals(d.reference().id(), successor.id(), "a successor is a revision of the same recipe");
            assertNotEquals(d.reference().revision(), successor.revision());
            assertTrue(Catalogue.contains(successor.id(), successor.revision()), "the successor is registered: " + successor);
            assertEquals(Catalogue.WorkloadForm.ACTOR_PLAN, Catalogue.describe(successor).workloadForm(), "the successor is a typed plan: " + successor);
        }
    }

    @Test void aSuccessorIsNeverAnotherLegacyRecipeAndNoTypedRevisionHasASuccessor() {
        for (var d : Catalogue.descriptors()) {
            if (d.workloadForm() == Catalogue.WorkloadForm.LEGACY_PHASES) continue;
            assertTrue(Catalogue.successorOf(d.reference()).isEmpty(), "only a legacy phase recipe has a successor: " + d.reference());
        }
    }

    /** One comparison of obligations; every difference is named, so a negative control can prove a lost obligation is found. */
    static List<String> lost(Catalogue.Entry old, Catalogue.Entry typed) {
        var lost = new ArrayList<String>();
        if (typed.actorWorkload().isEmpty()) return List.of("the successor is not a typed plan");
        if (!typed.phases().isEmpty()) lost.add("the successor still declares phases");
        var oldScenario = old.scenario();
        var scenario = typed.scenario();
        if (!oldScenario.cluster().equals(scenario.cluster())) lost.add("topology differs");
        if (!oldScenario.deadline().equals(scenario.deadline())) lost.add("deadline differs");
        if (!old.topic().equals(typed.topic()) || !old.group().equals(typed.group())) lost.add("topic or group differs");
        if (!old.maxClientTarget().equals(typed.maxClientTarget())) lost.add("client target ceiling differs");
        if (!old.parameters().stream().map(Fragment.Parameter::name).toList().equals(typed.parameters().stream().map(Fragment.Parameter::name).toList()))
            lost.add("parameters differ");
        lost.addAll(subsequence("step", oldScenario.steps(), scenario.steps()));
        for (var a : oldScenario.assertions()) {
            if (a instanceof ReadbackOracle) continue; // carried by the typed readbacks, compared below
            if (!scenario.assertions().contains(a)) lost.add("assertion lost: " + a);
        }
        lost.addAll(readbacks(old, typed));
        lost.addAll(records(old, typed));
        var checkpoints = actions(typed).stream().filter(Checkpoint.class::isInstance).map(a -> ((Checkpoint) a).name()).toList();
        lost.addAll(subsequence("checkpoint", old.phases().stream().map(Catalogue.Phase::checkpoint).filter(n -> !n.isEmpty()).toList(), checkpoints));
        lost.addAll(operations(old, typed));
        return lost;
    }

    private static <T> List<String> subsequence(String what, List<T> required, List<T> carried) {
        var lost = new ArrayList<String>();
        int at = 0;
        for (var item : required) {
            int found = carried.subList(at, carried.size()).indexOf(item);
            if (found < 0) { lost.add(what + " lost or reordered: " + item); continue; }
            at += found + 1;
        }
        return lost;
    }

    private static List<String> readbacks(Catalogue.Entry old, Catalogue.Entry typed) {
        var expected = old.phases().stream().flatMap(p -> p.readback().stream()).map(r -> r.isolation() + " " + r.records()).toList();
        var carried = actions(typed).stream().filter(Readback.class::isInstance).map(a -> (Readback) a).map(r -> r.isolation() + " " + r.records()).toList();
        return expected.equals(carried) ? List.of() : List.of("readback obligations differ: " + expected + " versus " + carried);
    }

    private static List<String> records(Catalogue.Entry old, Catalogue.Entry typed) {
        var expected = old.phases().stream().flatMap(p -> p.records().stream()).map(r -> r.partition() + "/" + r.key() + "/" + r.value()).toList();
        var carried = actions(typed).stream().filter(Produce.class::isInstance).flatMap(a -> ((Produce) a).records().stream())
                .map(r -> ((Fixed) r.partition()).partition() + "/" + r.key() + "/" + r.value()).toList();
        return expected.equals(carried) ? List.of() : List.of("records written differ: " + expected + " versus " + carried);
    }

    private static List<String> shape(List<studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult> checks) { return checks.stream().map(c -> c.partition() + "/" + c.offset() + "/" + c.error() + "/" + c.absent()).toList(); }
    private static List<String> legacyShape(List<Catalogue.OffsetCheck> checks) { return checks.stream().map(c -> c.partition() + "/" + c.offset() + "/" + c.errorCode() + "/" + c.absent()).toList(); }

    /** What each operation of a phase must become, stated independently of the migration. */
    private static List<String> operations(Catalogue.Entry old, Catalogue.Entry typed) {
        var lost = new ArrayList<String>();
        var kinds = actions(typed);
        for (var phase : old.phases()) {
            boolean carried = switch (phase.operation()) {
                case READY -> true;
                case PRODUCE, PRODUCE_RECOVER -> kinds.stream().anyMatch(Produce.class::isInstance);
                case COMMIT_TRANSACTION -> kinds.stream().anyMatch(a -> a instanceof EndTransaction e && e.commit());
                case ABORT_TRANSACTION -> kinds.stream().anyMatch(a -> a instanceof EndTransaction e && !e.commit());
                case METADATA -> kinds.stream().anyMatch(a -> a instanceof Metadata || a instanceof WireMetadata);
                case METADATA_EXPECT_TOPIC -> kinds.stream().anyMatch(a -> a instanceof WireMetadata w && w.expectedTopicError() == 0
                        && w.topic().equals(phase.topic().isEmpty() ? old.topic() : phase.topic()));
                case FIND_GROUP_COORDINATOR -> kinds.stream().anyMatch(a -> a instanceof LookupCoordinator);
                case COMMIT_OFFSET -> kinds.stream().anyMatch(a -> a instanceof GroupExchange g && g.operation() == GroupOperation.COMMIT && g.expectedError() == 0
                        && g.offset().orElse(-1) == phase.offset());
                case COMMIT_OFFSET_EXPECT_TIMEOUT -> kinds.stream().anyMatch(a -> a instanceof GroupExchange g && g.operation() == GroupOperation.COMMIT
                        && g.expectedError() == 7 && g.offset().orElse(-1) == phase.offset());
                case COMMIT_OFFSET_RETRY -> kinds.stream().filter(a -> a instanceof GroupExchange g && g.operation() == GroupOperation.COMMIT && g.expectedError() == 0
                        && g.offset().orElse(-1) == phase.offset()).count() >= 1;
                case COMMIT_PARTITIONS -> kinds.stream().anyMatch(a -> a instanceof PartitionedOffsetCommit c && shape(c.checks()).equals(legacyShape(phase.offsets())));
                case FETCH_COMMITTED_OFFSETS -> kinds.stream().anyMatch(a -> a instanceof PartitionedOffsetFetch f && shape(f.checks()).equals(legacyShape(phase.offsets())));
            };
            if (!carried) lost.add("operation not carried by an action: " + phase.operation());
        }
        return lost;
    }

    @Test void everySuccessorCarriesEveryObligationOfTheRecipeItReplaces() {
        for (var d : legacy()) {
            var successor = Catalogue.successorOf(d.reference()).orElseThrow();
            var old = entry(d.reference());
            var typed = entry(successor);
            // An older revision of a recipe that was strengthened in place (a retry readback, an exact log) is carried by the same successor as the newest:
            // only the newest revision is compared as a whole; the older ones must be contained in what the successor judges (below).
            if (!isNewestOfItsLineage(d.reference())) continue;
            assertEquals(List.of(), lost(old, typed), d.reference() + " -> " + successor);
        }
    }

    private static boolean isNewestOfItsLineage(Catalogue.Reference reference) {
        var successor = Catalogue.successorOf(reference).orElseThrow();
        return legacy().stream().filter(o -> Catalogue.successorOf(o.reference()).equals(Optional.of(successor)))
                .noneMatch(o -> o.reference().id().equals(reference.id()) && Integer.parseInt(o.reference().revision()) > Integer.parseInt(reference.revision())
                        && descends(o.reference(), reference));
    }

    /** The newest revision of a recipe is the one the whole comparison is made against, except where two revisions are distinct experiments (offset commit). */
    private static boolean descends(Catalogue.Reference newer, Catalogue.Reference older) {
        return Catalogue.successorOf(newer).equals(Catalogue.successorOf(older));
    }

    @Test void aSupersededRevisionIsContainedInTheSuccessorOfItsLineage() {
        for (var d : legacy()) {
            if (isNewestOfItsLineage(d.reference())) continue;
            var old = entry(d.reference());
            var typed = entry(Catalogue.successorOf(d.reference()).orElseThrow());
            var oldKinds = old.scenario().assertions().stream().filter(a -> !(a instanceof ReadbackOracle)).map(a -> a.getClass()).collect(Collectors.toSet());
            var kinds = typed.scenario().assertions().stream().map(a -> a.getClass()).collect(Collectors.toSet());
            assertTrue(kinds.containsAll(oldKinds), d.reference() + " judges " + oldKinds + " and its successor " + kinds);
            for (var step : old.scenario().steps().stream().filter(s -> s instanceof Step.Inject || s instanceof Step.Mutate).toList())
                assertTrue(typed.scenario().steps().contains(step), d.reference() + " loses " + step);
            var checkpoints = old.phases().stream().map(Catalogue.Phase::checkpoint).filter(n -> !n.isEmpty()).toList();
            assertEquals(List.of(), subsequence("checkpoint", checkpoints, actions(typed).stream().filter(Checkpoint.class::isInstance).map(a -> ((Checkpoint) a).name()).toList()));
        }
    }

    // Negative controls: the comparison finds each kind of lost obligation, so a green result above is not vacuous.

    private static Catalogue.Entry rebuilt(Catalogue.Entry typed, ActorWorkload plan, List<Step> steps, List<Assertion> assertions) {
        var s = typed.scenario();
        // The obligations derived from the plan (its reads and exact-wire responses) are restated by the entry from the plan it is given.
        assertions = assertions.stream().filter(a -> !(a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle) && !(a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle)).toList();
        var scenario = new Scenario(s.name(), s.cluster(), s.requirements(), steps, assertions, s.deadline(), s.compatibility(), s.variants(), s.premises(), s.resolvedFrom());
        return new Catalogue.Entry(typed.id(), typed.revision(), typed.description(), scenario, typed.parameters(), typed.arguments(), typed.topic(), typed.group(),
                List.of(), typed.instructions(), typed.nonIdempotentProducer(), typed.maxClientTarget(), Optional.of(plan));
    }

    private static ActorWorkload without(ActorWorkload plan, java.util.function.Predicate<Action> drop) {
        return new ActorWorkload(plan.topic(), plan.actors(), plan.actions().stream().filter(p -> !drop.test(p.action())).toList(), plan.interventionCheckpoints(), plan.initiallyAbsentPartitions());
    }

    @Test void theComparisonFindsAReadbackAssertionStepOrRecordThatIsDropped() {
        var old = entry(new Catalogue.Reference(Catalogue.PRODUCE, "8"));
        var typed = entry(Catalogue.successorOf(new Catalogue.Reference(Catalogue.PRODUCE, "8")).orElseThrow());
        assertEquals(List.of(), lost(old, typed));
        var plan = typed.actorWorkload().orElseThrow();
        var scenario = typed.scenario();

        var noReadback = rebuilt(typed, without(plan, a -> a instanceof Readback), scenario.steps(), scenario.assertions());
        assertTrue(lost(old, noReadback).stream().anyMatch(m -> m.startsWith("readback obligations differ")));

        var noAssertion = rebuilt(typed, plan, scenario.steps(), scenario.assertions().subList(1, scenario.assertions().size()));
        assertTrue(lost(old, noAssertion).stream().anyMatch(m -> m.startsWith("assertion lost")));

        var noFault = rebuilt(typed, plan, scenario.steps().stream().filter(s -> !(s instanceof Step.Inject)).toList(), scenario.assertions());
        assertTrue(lost(old, noFault).stream().anyMatch(m -> m.startsWith("step lost")));

        var noProduce = rebuilt(typed, without(plan, a -> a instanceof Produce p && p.records().get(0).value().endsWith("after")), scenario.steps(), scenario.assertions());
        assertTrue(lost(old, noProduce).stream().anyMatch(m -> m.startsWith("records written differ")));

        var noCheckpoint = rebuilt(typed, without(plan, a -> a instanceof Checkpoint c && c.name().equals("retried")),
                scenario.steps().stream().filter(s -> !(s instanceof Step.AwaitWorkloadCheckpoint a && a.name().equals("retried")) && !(s instanceof Step.ResumeWorkload r && r.name().equals("retried"))).toList(),
                scenario.assertions());
        assertTrue(lost(old, noCheckpoint).stream().anyMatch(m -> m.startsWith("checkpoint lost")));
    }
}
