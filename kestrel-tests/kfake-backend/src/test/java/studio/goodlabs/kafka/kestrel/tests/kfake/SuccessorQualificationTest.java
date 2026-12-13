// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.ElapsedIntervals;

/**
 * Which successors of the retired legacy phase recipes (#525, S7c) are consumer-bound qualified, judged by what was run and not by what a plan could project. The
 * levels are separate claims, and only the last is a qualification:
 *
 * <ol>
 *   <li><b>representable</b>: the successor is a typed actor plan;</li>
 *   <li><b>admissible</b>: every operation of it can be handed to a consumer's binding and its receipt admitted as it is reported;</li>
 *   <li><b>executable</b>: a real consumer implementation performed the operations on kfake (the fixtures below record the run);</li>
 *   <li><b>qualified</b>: the engine judged a positive run {@code PASSED} and a negative run {@code FAILED} or {@code INVALID}, and the Java local binding and the Go
 *       remote binding each produced exactly the recorded outcome ({@link RemoteBindingEquivalenceTest} here, {@code workflows/equivalence_test.go} in the Go suite).</li>
 * </ol>
 *
 * The recorded runs are the equivalence fixtures: a fixture exists only because both surfaces produced it, and neither side passes while it differs.
 */
class SuccessorQualificationTest {
    private static final Path FIXTURES = Path.of("..", "remote-go", "contracts", "equivalence");

    /** The successors of the retired phase recipes: exactly the typed plans of the recipe catalogue ({@code LegacyPhaseRetirementTest} holds each retirement). */
    private static final List<Catalogue.Reference> SUCCESSORS = List.of(
            new Catalogue.Reference(Catalogue.PRODUCE, "11"), new Catalogue.Reference(Catalogue.TRANSACTION, "8"),
            new Catalogue.Reference(Catalogue.OFFSET, "9"), new Catalogue.Reference(Catalogue.OFFSET, "10"),
            new Catalogue.Reference(Catalogue.LEADER, "5"), new Catalogue.Reference(Catalogue.DURABILITY, "3"),
            new Catalogue.Reference(Catalogue.ROUNDTRIP, "5"), new Catalogue.Reference(Catalogue.DISCOVERY, "3"),
            new Catalogue.Reference(Catalogue.METADATA_ISOLATION, "3"), new Catalogue.Reference(Catalogue.TRIGGERED_LEADER, "3"),
            new Catalogue.Reference(Catalogue.PARTIAL_COMMIT, "4"), new Catalogue.Reference(Catalogue.APPLIED_TIMEOUT, "5"));

    /** The outcome of every recorded run of an experiment, by the experiment the fixture names. */
    private static Map<Catalogue.Reference, List<String>> recordedRuns() throws IOException {
        var runs = new HashMap<Catalogue.Reference, List<String>>();
        try (var fixtures = Files.list(FIXTURES)) {
            for (var fixture : fixtures.filter(f -> f.getFileName().toString().endsWith(".shape")).toList()) {
                var lines = Files.readAllLines(fixture);
                var experiment = lines.get(0).split(" ");
                var outcome = lines.stream().filter(l -> l.startsWith("outcome ")).findFirst().orElseThrow().substring("outcome ".length());
                runs.computeIfAbsent(new Catalogue.Reference(experiment[1], experiment[2]), k -> new ArrayList<>()).add(outcome);
            }
        }
        return runs;
    }

    @Test void everySuccessorIsRepresentableAdmissibleAndQualifiedByARecordedPositiveAndNegativeRunOfARealConsumerOnBothSurfaces() throws IOException {
        var runs = recordedRuns();
        var unqualified = new ArrayList<String>();
        for (var successor : SUCCESSORS) {
            var plan = Catalogue.instantiate(successor.id(), successor.revision(), Map.of()).actorWorkload();
            assertThat(plan).as("representable: %s is a typed actor plan", successor).isPresent();
            for (var operation : plan.orElseThrow().operations())
                if (!(operation instanceof ActorWorkload.Checkpoint) && !ElapsedIntervals.enginePerformed(operation))
                    assertThat(ActorReportContract.admitsIncrementally(operation)).as("admissible: %s of %s", operation.getClass().getSimpleName(), successor).isTrue();
            var outcomes = runs.getOrDefault(successor, List.of());
            if (!outcomes.contains("PASSED") || outcomes.stream().noneMatch(o -> o.equals("FAILED") || o.equals("INVALID"))) unqualified.add(successor + " " + outcomes);
        }
        assertThat(unqualified).as("a successor is qualified only by a recorded run that passed and a recorded run that did not, each produced by both surfaces").isEmpty();
    }

    /**
     * The catalogue recipes whose read, poll, commit or exact-wire operations a real consumer application has performed (#525, S21). Listing one here is a claim that is
     * held to the same standard as a successor: a recorded run that passed and a recorded run that did not, each produced by the Java binding and the Go binding.
     */
    private static final List<Catalogue.Reference> CONSUMER_BOUND = List.of(ConsumerBindingWorkflowTest.RETENTION, ConsumerBindingWorkflowTest.LIFECYCLE,
            ConsumerBindingWorkflowTest.SHORTFALL, ConsumerBindingWorkflowTest.DUPLICATE);

    @Test void everyRecipeAConsumerApplicationPerformsForItsPollsReadsCommitsAndWireRequestsIsQualifiedByARecordedPositiveAndNegativeRunOnBothSurfaces() throws IOException {
        var runs = recordedRuns();
        var unqualified = new ArrayList<String>();
        for (var recipe : CONSUMER_BOUND) {
            var plan = Catalogue.instantiate(recipe.id(), recipe.revision(), Map.of()).actorWorkload().orElseThrow();
            for (var operation : plan.operations())
                if (!(operation instanceof ActorWorkload.Checkpoint) && !ElapsedIntervals.enginePerformed(operation))
                    assertThat(ActorReportContract.admitsIncrementally(operation)).as("admissible: %s of %s", operation.getClass().getSimpleName(), recipe).isTrue();
            var outcomes = runs.getOrDefault(recipe, List.of());
            if (!outcomes.contains("PASSED") || outcomes.stream().noneMatch(o -> o.equals("FAILED") || o.equals("INVALID"))) unqualified.add(recipe + " " + outcomes);
        }
        assertThat(unqualified).as("a recipe is qualified only by a recorded run that passed and a recorded run that did not, each produced by both surfaces").isEmpty();
    }

    @Test void aRecordedRunThatPassedNamesNoDefectAndOneThatFailedWasJudgedOnEvidenceNotOnAnOmission() throws IOException {
        // the fixtures are the record of the runs: a negative run is either FAILED (a wrong answer or an effect the broker does not show) or INVALID (an unreported
        // operation); never a PASSED run of a defective consumer
        try (var fixtures = Files.list(FIXTURES)) {
            for (var fixture : fixtures.filter(f -> f.getFileName().toString().endsWith(".shape")).toList()) {
                var name = fixture.getFileName().toString();
                var outcome = Files.readAllLines(fixture).stream().filter(l -> l.startsWith("outcome ")).findFirst().orElseThrow();
                if (name.contains("defective") || name.contains("unreported") || name.contains("another-offset") || name.contains("wrong-coordinator") || name.contains("accepts-every")
                        || name.contains("begins-lazily") || name.contains("impatient") || name.contains("skips-the-poll") || name.contains("shifted-offsets"))
                    assertThat(outcome).as("the run of a defective consumer, %s, is never a pass", name).isNotEqualTo("outcome PASSED");
            }
        }
    }
}
