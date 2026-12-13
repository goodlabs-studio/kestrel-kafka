// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import org.junit.jupiter.api.Test;

/**
 * S7c (#525): the recipes that were ordered lists of phases (run only through the Java-only PhaseExecutor bridge) are retired, and each has a typed actor-plan
 * successor. A retired revision is removed from the registration, not filtered: requesting it is an unknown revision, and nothing resolves it to the successor;
 * the caller that wants the successor names it.
 */
class LegacyPhaseRetirementTest {
    private record Retirement(Catalogue.Reference retired, Catalogue.Reference successor) {}

    private static Retirement retire(String id, String revision, String successor) {
        return new Retirement(new Catalogue.Reference(id, revision), new Catalogue.Reference(id, successor));
    }

    private static final List<Retirement> RETIRED = List.of(
            retire(Catalogue.PRODUCE, "5", "11"), retire(Catalogue.PRODUCE, "6", "11"), retire(Catalogue.PRODUCE, "7", "11"), retire(Catalogue.PRODUCE, "8", "11"), retire(Catalogue.PRODUCE, "10", "11"),
            retire(Catalogue.TRANSACTION, "3", "8"), retire(Catalogue.TRANSACTION, "4", "8"), retire(Catalogue.TRANSACTION, "7", "8"),
            retire(Catalogue.OFFSET, "1", "9"), retire(Catalogue.OFFSET, "2", "10"), retire(Catalogue.LEADER, "2", "5"), retire(Catalogue.LEADER, "4", "5"),
            retire(Catalogue.DURABILITY, "1", "3"), retire(Catalogue.ROUNDTRIP, "2", "5"), retire(Catalogue.ROUNDTRIP, "4", "5"), retire(Catalogue.DISCOVERY, "1", "3"),
            retire(Catalogue.METADATA_ISOLATION, "1", "3"), retire(Catalogue.METADATA_ISOLATION, "2", "3"), retire(Catalogue.TRIGGERED_LEADER, "1", "3"), retire(Catalogue.PARTIAL_COMMIT, "1", "4"), retire(Catalogue.PARTIAL_COMMIT, "3", "4"),
            retire(Catalogue.APPLIED_TIMEOUT, "2", "5"), retire(Catalogue.APPLIED_TIMEOUT, "4", "5"),
            retire(Catalogue.TRANSACTION, "6", "8"));

    @Test void noRegisteredRecipeIsAListOfPhasesAndEveryOneIsATypedPlan() {
        assertFalse(Catalogue.descriptors().isEmpty());
        for (var d : Catalogue.descriptors()) assertEquals(Catalogue.WorkloadForm.ACTOR_PLAN, d.workloadForm(), d.reference().toString());
        for (var e : Catalogue.list()) assertTrue(e.actorWorkload().isPresent(), e.id() + "@" + e.revision());
    }

    @Test void aRetiredRevisionIsNotFoundAndNeverResolvesToItsSuccessor() {
        for (var r : RETIRED) {
            var label = r.retired().id() + "@" + r.retired().revision();
            assertFalse(Catalogue.contains(r.retired().id(), r.retired().revision()), label);
            assertThrows(NoSuchElementException.class, () -> Catalogue.describe(r.retired()), label);
            assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(r.retired().id(), r.retired().revision(), Map.of()), label);
            assertTrue(Catalogue.descriptors().stream().noneMatch(d -> d.reference().equals(r.retired())), label);
            assertTrue(Catalogue.list().stream().noneMatch(e -> e.id().equals(r.retired().id()) && e.revision().equals(r.retired().revision())), label);
        }
    }

    @Test void everyRetiredRevisionHasARegisteredTypedSuccessorOfTheSameRecipe() {
        for (var r : RETIRED) {
            var label = r.retired() + " -> " + r.successor();
            assertTrue(Catalogue.contains(r.successor().id(), r.successor().revision()), label);
            assertEquals(Catalogue.WorkloadForm.ACTOR_PLAN, Catalogue.describe(r.successor()).workloadForm(), label);
            assertTrue(Integer.parseInt(r.successor().revision()) > Integer.parseInt(r.retired().revision()), "a successor is a later revision: " + label);
        }
    }

    /**
     * Consumer-bound qualification is outstanding for the successors whose actions have no inputs-only form yet (S7c; S13 gave the exact Metadata request and the
     * seeded record theirs, which brings metadata isolation in; the transaction followed with S14, and the exact-wire family (the two offset commits) with S21; discovery and the partial commit still wait for their own embedded expectations):
     * a consumer's own binding, Java or remote, can be handed only the successors below. This states the boundary; when the projection grows,
     * this test changes with it, and the claim that a successor is consumer-bindable never outruns it.
     */
    @Test void theSuccessorsAConsumerBindingCanBeHandedTodayAreThoseWhoseActionsAreAllInputsOnly() {
        var bindable = new java.util.TreeSet<String>();
        for (var r : RETIRED) {
            var plan = Catalogue.instantiate(r.successor().id(), r.successor().revision(), Map.of()).actorWorkload().orElseThrow();
            if (plan.operations().stream().allMatch(a -> a instanceof ActorWorkload.Checkpoint || ActionInputs.projectable(a))) bindable.add(r.successor().id() + "@" + r.successor().revision());
        }
        assertEquals(java.util.List.of(Catalogue.APPLIED_TIMEOUT + "@5", Catalogue.DURABILITY + "@3", Catalogue.LEADER + "@5", Catalogue.PRODUCE + "@11",
                Catalogue.TRIGGERED_LEADER + "@3", Catalogue.ROUNDTRIP + "@5", Catalogue.METADATA_ISOLATION + "@3", Catalogue.TRANSACTION + "@8",
                Catalogue.OFFSET + "@9", Catalogue.OFFSET + "@10", Catalogue.PARTIAL_COMMIT + "@4", Catalogue.DISCOVERY + "@3").stream().sorted().toList(), List.copyOf(bindable));
    }
}
