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

    /**
     * The outcome of every recorded run of a catalogue experiment as the catalogue states it, by the experiment the fixture names. A run of an experiment a consumer derived
     * from a revision by changing one input (the fixture says {@code derived ...} on its second line) is another definition and is never counted for the revision.
     */
    private static Map<Catalogue.Reference, List<String>> recordedRuns() throws IOException { return recordedRuns(false).entrySet().stream().collect(java.util.stream.Collectors.toMap(e -> e.getKey().reference(), Map.Entry::getValue, (a, b) -> a)); }

    /** The experiment a fixture records and how it was derived ({@code ""}: not derived). */
    private record Recorded(Catalogue.Reference reference, String derivation) {}

    private static Map<Recorded, List<String>> recordedRuns(boolean derived) throws IOException {
        var runs = new HashMap<Recorded, List<String>>();
        try (var fixtures = Files.list(FIXTURES)) {
            for (var fixture : fixtures.filter(f -> f.getFileName().toString().endsWith(".shape")).toList()) {
                var lines = Files.readAllLines(fixture);
                var experiment = lines.get(0).split(" ");
                var derivation = lines.get(1).startsWith("derived ") ? lines.get(1).substring("derived ".length()) : "";
                if (derived == derivation.isEmpty()) continue;
                var outcome = lines.stream().filter(l -> l.startsWith("outcome ")).findFirst().orElseThrow().substring("outcome ".length());
                runs.computeIfAbsent(new Recorded(new Catalogue.Reference(experiment[1], experiment[2]), derivation), k -> new ArrayList<>()).add(outcome);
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
    private static final List<Catalogue.Reference> CONSUMER_BOUND = java.util.stream.Stream.concat(ConsumerBindingWorkflowTest.RECIPES.stream(), java.util.stream.Stream.of(ConsumerBindingWorkflowTest.TOPIC_INCARNATION, ConsumerBindingWorkflowTest.OVERLAPPING_INIT, ConsumerBindingWorkflowTest.TRANSACTIONAL_OFFSET)).toList();

    /**
     * The experiments a consumer derived from a catalogue revision by changing one stated input, and the derivation each is qualified for. They are not catalogue revisions and
     * claim nothing for the revision they were derived from: they are held to the same standard (a recorded pass and a recorded non-pass on both surfaces) under their own name.
     */
    private static final Map<Recorded, String> DERIVED = Map.ofEntries(
            // the recovery branch of the transactional group client: the recipe commits on kfake, so the original is made unable to commit and the fresh session reprocesses the input
            Map.entry(new Recorded(ConsumerBindingWorkflowTest.GROUP_TRANSACTION, ConsumerBindingWorkflowTest.REFUSED_COMMIT_DERIVATION), "the transactional group client's recovery, the offset commit of the original refused"),
            // operation-family qualification (not catalogue-recipe qualification): hand-authored experiments held in tests, claiming nothing for any recipe that also uses the family
            Map.entry(new Recorded(ConsumerBindingWorkflowTest.SHORTFALL, "every exact Produce at v10"), "the exact Produce at version 10"),
            Map.entry(new Recorded(ConsumerBindingWorkflowTest.LIFECYCLE, "every answer observed only"), "an observed-only statement, which still requires every receipt (group member)"),
            Map.entry(new Recorded(ConsumerBindingWorkflowTest.RETENTION, "every answer observed only"), "an observed-only statement, which still requires every receipt (poll and offsets)"),
            Map.entry(new Recorded(ProbeFamilyEquivalenceTest.API_VERSIONS, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "the ApiVersions probe (operation family)"),
            Map.entry(new Recorded(ProbeFamilyEquivalenceTest.THROTTLE, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "the exact throttle probe (operation family)"),
            Map.entry(new Recorded(ProbeFamilyEquivalenceTest.THROTTLE, ProbeFamilyEquivalenceTest.HAND_AUTHORED + ", every answer observed only"), "the exact throttle probe, observed only with its receipt removed (operation family)"),
            Map.entry(new Recorded(ProbeFamilyEquivalenceTest.THROTTLE_FETCH, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "the exact throttle probe at Fetch v12 (operation family)"),
            Map.entry(new Recorded(ProbeFamilyEquivalenceTest.THROTTLE_FETCH, ProbeFamilyEquivalenceTest.HAND_AUTHORED + ", every answer observed only"), "the exact throttle probe at Fetch v12, observed only with its receipt removed (operation family)"),
            Map.entry(new Recorded(ProbeFamilyEquivalenceTest.THROTTLE_METADATA, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "the exact throttle probe at Metadata v12 (operation family)"),
            Map.entry(new Recorded(ProbeFamilyEquivalenceTest.THROTTLE_METADATA, ProbeFamilyEquivalenceTest.HAND_AUTHORED + ", every answer observed only"), "the exact throttle probe at Metadata v12, observed only with its receipt removed (operation family)"),
            Map.entry(new Recorded(ProbeFamilyEquivalenceTest.PROBE_PAIR, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "the paired protocol probe (operation family)"),
            Map.entry(new Recorded(KeyedProduceEquivalenceTest.KEYED_PRODUCE, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "the keyed Produce (operation family)"),
            Map.entry(new Recorded(KeyedProduceEquivalenceTest.KEYED_PRODUCE_NAMED_TOPIC, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "the keyed Produce of a named topic (operation family)"),
            Map.entry(new Recorded(TopicIdFetchEquivalenceTest.TOPIC_ID_FETCH, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "the Fetch addressed by an identity the application finds itself, v16 (operation family)"),
            Map.entry(new Recorded(TransactionVariantEquivalenceTest.PRODUCE_ATTEMPT, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "ProduceAttempt (operation family)"),
            Map.entry(new Recorded(TransactionVariantEquivalenceTest.PRODUCE_ATTEMPT_IN_TX, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "ProduceAttempt inside a transaction (operation family)"),
            Map.entry(new Recorded(TransactionVariantEquivalenceTest.COMMIT_SUCCEEDED, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "CommitAttempt success (operation family)"),
            Map.entry(new Recorded(TransactionVariantEquivalenceTest.COMMIT_REFUSED, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "CommitAttempt refusal then abandon (operation family)"),
            Map.entry(new Recorded(TransactionVariantEquivalenceTest.ABANDON_ABORT, ProbeFamilyEquivalenceTest.HAND_AUTHORED), "AbandonTransaction with abort (operation family)"));

    /** The experiments the team's order publisher performs beside the successors of the retired phase recipes (the first catalogue the equivalence fixtures were recorded for). */
    private static final List<Catalogue.Reference> PUBLISHER_BOUND = List.of(new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5"),
            new Catalogue.Reference("produce.held-head-pipeline", "7"), new Catalogue.Reference("produce.unknown-producer-recovery", "2"),
            new Catalogue.Reference("produce.existing-client-leader-move", "4"));

    /**
     * The ledger is exact: the experiments the fixtures record are the successors, the recipes the consumer application performs and the ones the order publisher performs, and
     * no other. A fixture for an experiment that no list claims, or a claim that no fixture backs, is a ledger that says more or less than what ran.
     */
    @Test void theExperimentsTheFixturesRecordAreExactlyTheOnesClaimedQualifiedAndNoOther() throws IOException {
        var claimed = new java.util.TreeSet<String>();
        for (var list : List.of(SUCCESSORS, CONSUMER_BOUND, PUBLISHER_BOUND)) list.forEach(r -> claimed.add(r.id() + " " + r.revision()));
        var recorded = new java.util.TreeSet<String>();
        recordedRuns().keySet().forEach(r -> recorded.add(r.id() + " " + r.revision()));
        assertThat(recorded).as("the experiments with a recorded run").isEqualTo(claimed);
    }

    @Test void everyDerivedExperimentIsQualifiedByARecordedPositiveAndNegativeRunOnBothSurfaces() throws IOException {
        var runs = recordedRuns(true);
        assertThat(runs.keySet()).as("a derived fixture is qualified here or it claims nothing: the derived experiments the fixtures record are exactly those listed").isEqualTo(DERIVED.keySet());
        for (var derived : DERIVED.entrySet()) {
            var outcomes = runs.get(derived.getKey());
            assertThat(outcomes).as("%s: a recorded run that passed", derived.getValue()).contains("PASSED");
            assertThat(outcomes.stream().filter(o -> o.equals("FAILED") || o.equals("INVALID")).toList()).as("%s: recorded runs that did not pass", derived.getValue()).isNotEmpty();
        }
    }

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
                        || name.contains("begins-lazily") || name.contains("impatient") || name.contains("skips-the-poll") || name.contains("shifted-offsets") || name.contains("sends-nothing") || name.contains("wrong-range") || name.contains("wrong-throttle") || name.contains("wrong-outcome")
                        || name.contains("reports-a-pending-offset-as-stable") || name.contains("stages-nothing") || name.contains("transaction-sends-nothing") || name.contains("fetches-nothing") || name.contains("reports-the-current-topic-id") || name.contains("resolves-nothing") || name.contains("wrong-consumed") || name.contains("empty-consumed") || name.contains("omits-consumed"))
                    assertThat(outcome).as("the run of a defective consumer, %s, is never a pass", name).isNotEqualTo("outcome PASSED");
            }
        }
    }
}
