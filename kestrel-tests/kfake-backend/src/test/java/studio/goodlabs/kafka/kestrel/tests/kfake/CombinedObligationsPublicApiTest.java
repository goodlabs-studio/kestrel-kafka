// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.CountOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoUnjustifiedDuplicatesOracle;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;

/**
 * The extensibility fixture "combine retry identity, record equality, cardinality and absence obligations" of the operation and evidence algebra,
 * through the public consumer API only (#525, S19b): a team's own publisher wired as an {@code OperationBinding}, the catalogue entry of the lost
 * acknowledgement, an extension that adds the obligations the entry does not state, a {@link ExecutionRequest} and the {@link Kestrel} facade, against the
 * real kfake sidecar. No scenario execution service, step runner or workload driver is used. {@code CombinedObligationsFixtureTest} states the same
 * obligations to the engine, and {@code workflow_combined_obligations_test.go} to a remote consumer.
 *
 * <p>One experiment proves: the retry reused the producer identity of the lost send (retry identity: the entry's own); the log holds the records
 * exactly, byte for byte (record equality: the entry's own); the partition ends at the stated offsets (cardinality of state: the entry's own) and the
 * broker saw exactly two Produce requests naming the partition between the baseline and the retry (cardinality of traffic: the extension's); and no
 * second producer identity (an InitProducerId count of exactly one) and no DUPLICATE_SEQUENCE_NUMBER (an absence) appeared (the extension's). The
 * obligations are conjunctive: each must pass and none masks another, and the inventory of what was judged must hold every one that was declared, so that an
 * obligation a consumer left out cannot be mistaken for one that passed.
 */
class CombinedObligationsPublicApiTest {
    private static final Catalogue.Reference LOST_ACKNOWLEDGEMENT = new Catalogue.Reference("produce.after-apply-response-loss-retry", "11");
    private static final String TOPIC = "orders";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final Duration BOUND = Duration.ofMinutes(5);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    // what the catalogue entry already states (read from the entry below, and named here so that a test can say which one failed)
    private static final String PREMISE = "fault-applied:lost=1";
    private static final String RETRY_IDENTITY = "idempotent retry identity for lost";
    private static final String CARDINALITY_OF_STATE = "isolated partition end offsets";
    private static final List<String> RECORD_EQUALITY = List.of("exact-log:records", "exact-log:retry-records");
    /** The records the application's own consumer read back, judged against what the entry states: record equality as the application sees it. */
    private static final String READBACK = "required actor reads";

    // what the extension adds: the original Produce and one retry name the partition between the baseline and the retry; one identity; no duplicate sequence
    private static final Assertion CARDINALITY_OF_TRAFFIC = new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 2, "before", "retry")
            .onPartition(PARTITION);
    private static final Assertion NO_SECOND_IDENTITY = new CountOracle(KnownKafkaIds.INIT_PRODUCER_ID, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 1);
    private static final Assertion NO_DUPLICATE_SEQUENCE = CountOracle.neverReporting(KnownKafkaIds.PRODUCE, KafkaErrorCode.of(46));
    /** No record is in the final log more often than the operations sent it: judged from the typed receipts of the sends and the entry's own log witness, never from a report. */
    private static final Assertion NO_UNJUSTIFIED_DUPLICATE = new NoUnjustifiedDuplicatesOracle(List.of("records"));

    /** Every obligation the combined experiment declares, by the name its result carries. */
    private static final List<String> DECLARED = List.of(PREMISE, RETRY_IDENTITY, RECORD_EQUALITY.get(0), RECORD_EQUALITY.get(1), READBACK, CARDINALITY_OF_STATE,
            CARDINALITY_OF_TRAFFIC.name(), NO_SECOND_IDENTITY.name(), NO_DUPLICATE_SEQUENCE.name(), NO_UNJUSTIFIED_DUPLICATE.name());

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static List<AssertionResult> judged(ScenarioOutcome outcome) {
        return outcome instanceof ScenarioOutcome.Passed passed ? passed.assertions() : outcome instanceof ScenarioOutcome.Failed failed ? failed.assertions() : List.of();
    }

    /** The declared obligations a run did not judge: the assertion inventory is complete only when this is empty. */
    private static Set<String> unjudged(ScenarioOutcome outcome, List<String> declared) {
        var seen = judged(outcome).stream().map(AssertionResult::assertion).toList();
        var missing = new LinkedHashSet<>(declared);
        missing.removeAll(seen);
        return missing;
    }

    private static List<String> failedNames(ScenarioOutcome outcome) {
        return judged(outcome).stream().filter(a -> !a.passed()).map(AssertionResult::assertion).toList();
    }

    private static List<String> passedNames(ScenarioOutcome outcome) {
        return judged(outcome).stream().filter(AssertionResult::passed).map(AssertionResult::assertion).toList();
    }

    private ScenarioOutcome run(SidecarProcess sidecar, List<Assertion> added, OrderPublisher.Recovery recovery) throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_ACKNOWLEDGEMENT, Arguments.of("topic", TOPIC, "prefix", "example-"));
            // what the entry states itself is judged whatever the extension says: the base is never edited and never waived
            assertThat(entry.scenario().assertions()).extracting(Assertion::name).contains(PREMISE, RETRY_IDENTITY, CARDINALITY_OF_STATE).containsAll(RECORD_EQUALITY);
            var combined = kestrel.scenarios().compose(entry, new ScenarioExtension("combined-obligations", List.of(), List.of(), added));
            var request = ExecutionRequest.of(combined).on(target(sidecar)).policy(JUDGED).operations(new OrderPublisherBinding(recovery));
            assertThat(kestrel.scenarios().preflight(request).canProceed()).as("preflight").isTrue();
            return kestrel.scenarios().run(request, BOUND).scenario().outcome();
        }
    }

    @Test
    void aPublisherThatRecoversByRetryingSatisfiesRetryIdentityRecordEqualityCardinalityAndAbsenceTogether() throws Exception {
        try (var sidecar = new SidecarProcess(0)) {
            var outcome = run(sidecar, List.of(CARDINALITY_OF_TRAFFIC, NO_SECOND_IDENTITY, NO_DUPLICATE_SEQUENCE, NO_UNJUSTIFIED_DUPLICATE), OrderPublisher.Recovery.RETRIES);

            assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(unjudged(outcome, DECLARED)).as("every declared obligation was actually judged").isEmpty();
            assertThat(judged(outcome)).allMatch(AssertionResult::passed);
            assertThat(passedNames(outcome)).containsAll(DECLARED);
        }
    }

    /** Negative control: the same premises (the same applied fault, an idempotent producer), and only the recovery is wrong. */
    @Test
    void aPublisherThatResendsFromANewProducerFailsEachObligationItBreaksByNameWhileThePremiseAndTheObligationsItLeavesIntactStillPass() throws Exception {
        try (var sidecar = new SidecarProcess(0)) {
            var outcome = run(sidecar, List.of(CARDINALITY_OF_TRAFFIC, NO_SECOND_IDENTITY, NO_DUPLICATE_SEQUENCE, NO_UNJUSTIFIED_DUPLICATE), OrderPublisher.Recovery.RESENDS_FROM_A_NEW_PRODUCER);

            assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
            assertThat(unjudged(outcome, DECLARED)).as("every declared obligation was judged, the failing ones too").isEmpty();
            // the resend duplicates the applied write under a new identity: the retry identity, the exact logs (and the application's own readback of them), the
            // end offsets and the single identity all break, and nothing else does
            assertThat(failedNames(outcome)).containsExactlyInAnyOrder(RETRY_IDENTITY, RECORD_EQUALITY.get(0), RECORD_EQUALITY.get(1), READBACK, CARDINALITY_OF_STATE,
                    NO_SECOND_IDENTITY.name(), NO_UNJUSTIFIED_DUPLICATE.name());
            // the fault was applied (the premise), the broker still saw one original and one resend naming the partition, and it reported no duplicate sequence
            assertThat(passedNames(outcome)).contains(PREMISE, CARDINALITY_OF_TRAFFIC.name(), NO_DUPLICATE_SEQUENCE.name());
        }
    }

    /** Negative control for the inventory: an experiment that leaves an obligation out is flagged, however its verdict reads. */
    @Test
    void anExperimentThatOmitsAnObligationIsFlaggedByTheAssertionInventoryAndTheOmittedDefectIsInvisibleToTheRest() throws Exception {
        try (var sidecar = new SidecarProcess(0)) {
            var omitted = List.of(CARDINALITY_OF_TRAFFIC, NO_DUPLICATE_SEQUENCE, NO_UNJUSTIFIED_DUPLICATE);
            var outcome = run(sidecar, omitted, OrderPublisher.Recovery.RESENDS_FROM_A_NEW_PRODUCER);

            assertThat(unjudged(outcome, DECLARED)).as("the obligation the consumer left out is named").containsExactly(NO_SECOND_IDENTITY.name());
            assertThat(failedNames(outcome)).as("the second identity is the one defect nothing else here states").doesNotContain(NO_SECOND_IDENTITY.name());
            // and a run that judged everything it declared is not flagged: the flag is the omission, not the verdict
            assertThat(unjudged(outcome, omitted.stream().map(Assertion::name).toList())).isEmpty();
        }
    }
}
