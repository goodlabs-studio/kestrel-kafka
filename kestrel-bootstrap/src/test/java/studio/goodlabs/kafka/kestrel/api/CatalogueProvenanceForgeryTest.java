// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * A catalogue origin is a verified fact about a definition, never a claim a caller can assert: it cannot be carried by a request
 * however the request is constructed, so a run's provenance never names a revision the catalogue does not register for that definition.
 */
class CatalogueProvenanceForgeryTest {
    private static Catalogue.Entry genuine() {
        return pick(e -> true);
    }

    private static Catalogue.Entry pick(java.util.function.Predicate<Catalogue.Entry> shape) {
        return Catalogue.list().stream().filter(e -> e.actorWorkload().isPresent()).filter(shape).findFirst().orElseThrow();
    }

    private static Catalogue.Entry with(Catalogue.Entry e, String id, String revision, PortableScenario definition, Map<String, String> arguments) {
        return new Catalogue.Entry(id, revision, e.description(), definition, e.parameters(), arguments, e.topic(), e.group(), e.phases(), e.instructions(),
                e.nonIdempotentProducer(), e.maxClientTarget());
    }

    private static Scenario rebuilt(Scenario s, List<Step> steps, List<Assertion> assertions) {
        return new Scenario(s.name(), s.cluster(), s.requirements(), steps, assertions, s.deadline(), s.compatibility(), s.variants(), s.premises(), s.resolvedFrom());
    }

    private static Catalogue.Entry withScenario(Catalogue.Entry e, UnaryOperator<Scenario> change) {
        return with(e, e.id(), e.revision(), new PortableScenario(change.apply(e.scenario()), e.definition().workload()), e.arguments());
    }

    private static List<Catalogue.Entry> forgeries() {
        var e = genuine();
        var forgeries = new ArrayList<Catalogue.Entry>();
        forgeries.add(with(e, e.id(), "99", e.definition(), e.arguments()));
        forgeries.add(with(e, "no.such.recipe", e.revision(), e.definition(), e.arguments()));
        var wrong = new java.util.LinkedHashMap<>(e.arguments());
        wrong.put("topic", "another-topic");
        forgeries.add(with(e, e.id(), e.revision(), e.definition(), Map.copyOf(wrong)));

        var stepped = pick(x -> x.scenario().steps().stream().anyMatch(Step.AwaitFaultApplied.class::isInstance));
        var steps = new ArrayList<>(stepped.scenario().steps());
        for (int i = 0; i < steps.size(); i++) {
            if (steps.get(i) instanceof Step.AwaitFaultApplied applied) {
                steps.set(i, new Step.AwaitFaultApplied(applied.rule(),
                        applied.timeout().equals(Duration.ofSeconds(7)) ? Duration.ofSeconds(8) : Duration.ofSeconds(7)));
                break;
            }
        }
        forgeries.add(withScenario(stepped, s -> rebuilt(s, steps, s.assertions())));

        var judged = pick(x -> x.scenario().assertions().stream().anyMatch(RetryIdentityOracle.class::isInstance));
        var assertions = new ArrayList<>(judged.scenario().assertions());
        for (int i = 0; i < assertions.size(); i++) {
            if (assertions.get(i) instanceof RetryIdentityOracle retry) {
                assertions.set(i, new RetryIdentityOracle(retry.rule(), retry.partition(), retry.after() + "-elsewhere", retry.appliedErrorCode(),
                        retry.beforeApply(), retry.nonIdempotent()));
                break;
            }
        }
        forgeries.add(withScenario(judged, s -> rebuilt(s, s.steps(), assertions)));

        var plan = e.actorWorkload().orElseThrow();
        var actors = new ArrayList<>(plan.actors());
        actors.set(0, actors.get(0).withMetadataMaxAge(actors.get(0).metadataMaxAgeMillis() + 1000));
        forgeries.add(with(e, e.id(), e.revision(), new PortableScenario(e.scenario(), new WorkloadContract.ActorPlan(PlanBuilder.legacy(plan.topic(), actors, plan.operations(), plan.interventionCheckpoints(), plan.initiallyAbsentPartitions()))),
                e.arguments()));
        return forgeries;
    }

    @Test void aGenuineEntryIsAcceptedByTheCanonicalTypeAndByTheDraft() {
        var e = genuine();
        var source = new DefinitionSource.Portable(e.definition(), Optional.of(e));
        assertEquals(Optional.of(e), source.origin());
        ExecutionRequest.of(e);
    }

    @Test void directConstructionCannotAssertACatalogueOriginThatIsNotRegistered() {
        for (var forged : forgeries()) {
            assertThrows(IllegalArgumentException.class, () -> new DefinitionSource.Portable(forged.definition(), Optional.of(forged)),
                    forged.id() + "@" + forged.revision() + " carried an origin nothing verified");
        }
    }

    @Test void theDraftRefusesTheSameForgeries() {
        for (var forged : forgeries()) {
            assertThrows(IllegalArgumentException.class, () -> ExecutionRequest.of(forged), forged.id() + "@" + forged.revision());
        }
    }

    @Test void aGenuineEntryCannotLendItsOriginToADifferentDefinition() {
        var e = genuine();
        var other = pick(x -> !x.id().equals(e.id()));
        assertThrows(IllegalArgumentException.class, () -> new DefinitionSource.Portable(other.definition(), Optional.of(e)));
    }
}
