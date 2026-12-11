// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle;

/** {@link Catalogue#verify} establishes behavioural equivalence with the registered recipe, not a resemblance of it. */
class CatalogueVerifyTest {
    private static Catalogue.Entry genuine() { return pick(e -> true); }

    private static Catalogue.Entry pick(java.util.function.Predicate<Catalogue.Entry> shape) {
        return Catalogue.list().stream().filter(e -> e.actorWorkload().isPresent()).filter(shape).findFirst()
                .orElseThrow(() -> new AssertionError("the catalogue holds no recipe of the shape this case alters"));
    }

    private static Catalogue.Entry withScenario(Catalogue.Entry e, UnaryOperator<Scenario> change) {
        var s = e.scenario();
        var changed = change.apply(s);
        return new Catalogue.Entry(e.id(), e.revision(), e.description(), new PortableScenario(changed, e.definition().externalWorkload(), e.actorWorkload()),
                e.parameters(), e.arguments(), e.topic(), e.group(), e.phases(), e.instructions(), e.nonIdempotentProducer(), e.maxClientTarget());
    }

    private static Scenario rebuilt(Scenario s, List<Step> steps, List<Assertion> assertions) {
        return new Scenario(s.name(), s.cluster(), s.requirements(), steps, assertions, s.deadline(), s.compatibility(), s.variants(), s.premises(), s.resolvedFrom());
    }

    @Test void aGenuineEntryIsVerified() {
        var e = genuine();
        assertDoesNotThrow(() -> Catalogue.verify(e));
        assertDoesNotThrow(() -> Catalogue.verify(Catalogue.instantiate(e.id(), e.revision(), e.arguments())));
    }

    @Test void everyRegisteredEntryVerifies() {
        for (var e : Catalogue.list()) assertDoesNotThrow(() -> Catalogue.verify(e), e.id());
    }

    @Test void aFabricatedRevisionOrUnknownIdIsRefused() {
        var e = genuine();
        var revision = new Catalogue.Entry(e.id(), "99", e.description(), e.definition(), e.parameters(), e.arguments(), e.topic(), e.group(),
                e.phases(), e.instructions(), e.nonIdempotentProducer(), e.maxClientTarget());
        var id = new Catalogue.Entry("no.such.recipe", e.revision(), e.description(), e.definition(), e.parameters(), e.arguments(), e.topic(), e.group(),
                e.phases(), e.instructions(), e.nonIdempotentProducer(), e.maxClientTarget());
        assertThrows(IllegalArgumentException.class, () -> Catalogue.verify(revision));
        assertThrows(IllegalArgumentException.class, () -> Catalogue.verify(id));
    }

    @Test void aStepOfTheSameClassWithDifferentContentIsRefused() {
        var e = pick(x -> x.scenario().steps().stream().anyMatch(Step.AwaitFaultApplied.class::isInstance));
        var steps = new ArrayList<>(e.scenario().steps());
        for (int i = 0; i < steps.size(); i++) {
            if (steps.get(i) instanceof Step.AwaitFaultApplied applied) {
                var longer = applied.timeout().equals(Duration.ofSeconds(7)) ? Duration.ofSeconds(8) : Duration.ofSeconds(7);
                steps.set(i, new Step.AwaitFaultApplied(applied.rule(), longer));
                break;
            }
        }
        var altered = withScenario(e, s -> rebuilt(s, steps, s.assertions()));
        assertNotEquals(e.scenario().steps(), altered.scenario().steps());
        assertThrows(IllegalArgumentException.class, () -> Catalogue.verify(altered));
    }

    @Test void anAssertionWithTheSameNameAndDifferentContentIsRefused() {
        var e = pick(x -> x.scenario().assertions().stream().anyMatch(RetryIdentityOracle.class::isInstance));
        var assertions = new ArrayList<>(e.scenario().assertions());
        for (int i = 0; i < assertions.size(); i++) {
            if (assertions.get(i) instanceof RetryIdentityOracle retry) {
                assertions.set(i, new RetryIdentityOracle(retry.rule(), retry.partition(), retry.after() + "-elsewhere", retry.appliedErrorCode(),
                        retry.beforeApply(), retry.nonIdempotent()));
                break;
            }
        }
        var altered = withScenario(e, s -> rebuilt(s, s.steps(), assertions));
        assertTrue(altered.scenario().assertions().stream().map(Assertion::name).toList()
                .equals(e.scenario().assertions().stream().map(Assertion::name).toList()), "the alteration keeps every assertion name");
        assertNotEquals(e.scenario().assertions(), altered.scenario().assertions());
        assertThrows(IllegalArgumentException.class, () -> Catalogue.verify(altered));
    }

    @Test void aModifiedWorkloadPlanIsRefused() {
        var e = genuine();
        var plan = e.actorWorkload().orElseThrow();
        var actors = new ArrayList<>(plan.actors());
        actors.set(0, actors.get(0).withMetadataMaxAge(actors.get(0).metadataMaxAgeMillis() + 1000));
        var reordered = new ActorWorkload(plan.topic(), actors, plan.actions(), plan.interventionCheckpoints(), plan.initiallyAbsentPartitions());
        assertNotEquals(plan, reordered, "a plan with one actor's metadata age changed is a different plan");
        var altered = new Catalogue.Entry(e.id(), e.revision(), e.description(),
                new PortableScenario(e.scenario(), true, Optional.of(reordered)), e.parameters(), e.arguments(), e.topic(), e.group(), e.phases(),
                e.instructions(), e.nonIdempotentProducer(), e.maxClientTarget());
        assertThrows(IllegalArgumentException.class, () -> Catalogue.verify(altered));
    }

    @Test void argumentsThatDoNotBelongToTheClaimedRevisionAreRefused() {
        var e = genuine();
        var wrong = new java.util.LinkedHashMap<>(e.arguments());
        wrong.put("topic", "another-topic");
        var altered = new Catalogue.Entry(e.id(), e.revision(), e.description(), e.definition(), e.parameters(), Map.copyOf(wrong), e.topic(), e.group(),
                e.phases(), e.instructions(), e.nonIdempotentProducer(), e.maxClientTarget());
        assertThrows(IllegalArgumentException.class, () -> Catalogue.verify(altered));
    }
}
