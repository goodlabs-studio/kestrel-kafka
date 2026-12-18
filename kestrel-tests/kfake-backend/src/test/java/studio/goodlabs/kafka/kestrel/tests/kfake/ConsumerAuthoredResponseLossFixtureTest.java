// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.api.authoring.Faults;
import studio.goodlabs.kafka.kestrel.api.authoring.Selectors;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.CountOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The first extensibility fixture of the operation and evidence algebra, executable (algebra fixture 1, "change the fault occurrence and
 * the record sequence of a response-loss experiment"; #525, S22d): a consumer-authored experiment that loses the acknowledgement of the
 * <em>second</em> of three records, then requires that the retry kept its identity and that the log holds the three records exactly once, in
 * order. It is authored with the public abstractions only ({@link PlanBuilder}, {@link Selectors}, {@link Faults}, the existing oracles and
 * invariants) and run through the managed executor on a real kfake sidecar. It adds no core type, no oracle, no receipt family and no wire field.
 *
 * <p>That the <em>second</em> acknowledgement was lost is itself judged, not assumed: the Produce requests that named the partition between
 * the witness taken after the first record and the witness taken after the second are counted, and exactly two (the original and its retry)
 * lie there. The negative controls change one thing of the otherwise identical experiment: the fault names another record (the first, the
 * third) or the claimed record sequence is wrong. Each must end {@code Failed} on the obligation it breaks, by name.
 */
class ConsumerAuthoredResponseLossFixtureTest {
    private static final String TOPIC = "orders";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final RuleId RULE = new RuleId("lose-the-ack");
    private static final List<String> RECORDS = List.of("a", "b", "c");

    private static final String FAULT_APPLIED = new FaultAppliedAssertion(RULE, 1).name();
    private static final String RETRY_IDENTITY = new RetryIdentityOracle(RULE, PARTITION, "retried").name();
    private static final String LOSS_IS_OF_THE_SECOND = traffic().name();
    private static final String ENDS = "end offsets follow the records";
    private static final String THREE_RECORDS_ONCE = exactLog(RECORDS).name();

    private static SidecarProcess sidecar;

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }

    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    private static ActorWorkload.Record record(String value) { return new ActorWorkload.Record(new ActorWorkload.Fixed(0), value); }

    private static Step offsets(String name, Step.WitnessTiming timing) {
        return new Step.Witness(name, new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)), ConsistencyGuarantee.AT_LEAST_FRONTIER), timing);
    }

    /** Exactly two Produce requests named the partition between the first record and the second: the second was sent twice, the others once. */
    private static CountOracle traffic() {
        return new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 2, "after-first", "retried").onPartition(PARTITION);
    }

    private static ExactLogOracle exactLog(List<String> values) {
        var records = new ArrayList<StateValue.LogRecord>();
        for (int i = 0; i < values.size(); i++) records.add(new StateValue.LogRecord(i, null, values.get(i).getBytes(StandardCharsets.UTF_8)));
        return new ExactLogOracle(WitnessRef.log("log"), PARTITION, 0, values.size(), records);
    }

    /**
     * The experiment: three acknowledged records from an idempotent producer, and the response of the Produce that carries record {@code lostRecord}
     * (1 to 3) lost after it applied. The loss is armed at the cooperative checkpoint that precedes that record, the way the catalogue's own recipe arms
     * it, because {@link RetryIdentityOracle} judges the first Produce after the arming as the faulted request and the window ends at its witness.
     */
    private static PortableScenario experiment(int lostRecord, List<String> claimedLog) {
        var plan = new PlanBuilder();
        plan.operation("open", new ActorWorkload.Open("writer"));
        plan.operation("pause-ready", new ActorWorkload.Checkpoint("ready"));
        plan.operation("send-a", new ActorWorkload.Produce("writer", List.of(record("a")), 60_000)).expecting(Expect.acknowledged());
        plan.operation("pause-after-first", new ActorWorkload.Checkpoint("after-first"));
        plan.operation("send-b", new ActorWorkload.Produce("writer", List.of(record("b")), 60_000)).expecting(Expect.acknowledged());
        plan.operation("pause-retried", new ActorWorkload.Checkpoint("retried"));
        plan.operation("send-c", new ActorWorkload.Produce("writer", List.of(record("c")), 60_000)).expecting(Expect.acknowledged());
        plan.operation("close", new ActorWorkload.Close("writer"));
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.idempotentProducer("writer")));
        var lose = new Step.Inject(Faults.loseResponseAfterApply(RULE, Selectors.produce(TOPIC, 0).build()));
        var checkpoints = List.of("ready", "after-first", "retried");
        var steps = new ArrayList<Step>();
        steps.add(new Step.StartWorkload());
        for (int i = 0; i < checkpoints.size(); i++) {
            var name = checkpoints.get(i);
            steps.add(new Step.AwaitWorkloadCheckpoint(name));
            steps.add(offsets(i == 0 ? "empty" : name, Step.WitnessTiming.WHEN_REACHED));
            if (i + 1 == lostRecord) steps.add(lose);
            steps.add(new Step.ResumeWorkload(name));
        }
        steps.add(new Step.AwaitWorkload());
        steps.add(offsets("final", Step.WitnessTiming.AFTER_WORKLOAD));
        steps.add(new Step.Witness("log", new StateRequest(new StateQuery.LogRead(PARTITION, 32, ReadIsolation.READ_UNCOMMITTED), ConsistencyGuarantee.UNORDERED),
                Step.WitnessTiming.AFTER_WORKLOAD));
        return ScenarioBuilder.named("authored.lose-the-second-acknowledgement")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)))
                .steps(steps.toArray(Step[]::new))
                .assertions(new FaultAppliedAssertion(RULE, 1), new RetryIdentityOracle(RULE, PARTITION, "retried"), traffic(),
                        new StateInvariantOracle(ENDS, List.of(new StateInvariant.EndOffset("empty", PARTITION, Comparison.EXACTLY, 0),
                                new StateInvariant.EndOffset("after-first", PARTITION, Comparison.EXACTLY, 1),
                                new StateInvariant.EndOffset("retried", PARTITION, Comparison.EXACTLY, 2),
                                new StateInvariant.EndOffset("final", PARTITION, Comparison.EXACTLY, 3))),
                        exactLog(claimedLog))
                .assertions(plan.assertions(TOPIC))
                .deadline(Duration.ofMinutes(5))
                .buildPortable(workload);
    }

    private static ScenarioOutcome run(PortableScenario definition) throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var request = ExecutionRequest.of(definition).on(new ExecutionTarget("kfake", Map.of("address", sidecar.address())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().preflight(request).canProceed()).as("preflight").isTrue();
            return kestrel.scenarios().run(request, Duration.ofMinutes(5)).scenario().outcome();
        }
    }

    private static List<AssertionResult> judged(ScenarioOutcome outcome) {
        return outcome instanceof ScenarioOutcome.Passed passed ? passed.assertions() : outcome instanceof ScenarioOutcome.Failed failed ? failed.assertions() : List.of();
    }

    private static List<String> failedNames(ScenarioOutcome outcome) { return judged(outcome).stream().filter(a -> !a.passed()).map(AssertionResult::assertion).toList(); }

    private static List<String> passedNames(ScenarioOutcome outcome) { return judged(outcome).stream().filter(AssertionResult::passed).map(AssertionResult::assertion).toList(); }

    @Test void theSecondOfThreeAcknowledgementsIsLostAndTheRetryKeepsItsIdentityWhileTheLogHoldsTheThreeRecordsOnce() throws Exception {
        var outcome = run(experiment(2, RECORDS));

        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(passedNames(outcome)).as("every obligation of the experiment was judged and passed")
                .contains(FAULT_APPLIED, RETRY_IDENTITY, LOSS_IS_OF_THE_SECOND, ENDS, THREE_RECORDS_ONCE);
        assertThat(judged(outcome)).allMatch(AssertionResult::passed);
    }

    /** Negative control: the same experiment losing the first acknowledgement is not the experiment that was claimed. */
    @Test void aLossOfTheFirstAcknowledgementIsNotTheLossOfTheSecond() throws Exception {
        var outcome = run(experiment(1, RECORDS));

        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedNames(outcome)).contains(LOSS_IS_OF_THE_SECOND);
        assertThat(passedNames(outcome)).as("the log is still right: only the attribution of the loss differs").contains(THREE_RECORDS_ONCE);
    }

    /** Negative control: losing the third acknowledgement, after the witness that follows the second record, is not the experiment either. */
    @Test void aLossOfTheThirdAcknowledgementIsNotTheLossOfTheSecond() throws Exception {
        var outcome = run(experiment(3, RECORDS));

        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedNames(outcome)).contains(LOSS_IS_OF_THE_SECOND);
        assertThat(passedNames(outcome)).contains(THREE_RECORDS_ONCE);
    }

    /** Negative control: the second loss was applied and retried, but the claimed sequence is wrong, so the exact log is the one obligation that fails. */
    @Test void aClaimedRecordSequenceOtherThanTheOneWrittenFailsTheExactLogAlone() throws Exception {
        var outcome = run(experiment(2, List.of("a", "c", "b")));

        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedNames(outcome)).containsExactly(exactLog(List.of("a", "c", "b")).name());
        assertThat(passedNames(outcome)).contains(FAULT_APPLIED, RETRY_IDENTITY, LOSS_IS_OF_THE_SECOND, ENDS);
    }
}
