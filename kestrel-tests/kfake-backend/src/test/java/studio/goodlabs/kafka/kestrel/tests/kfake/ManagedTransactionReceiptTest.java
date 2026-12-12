// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * The managed executor reports the transaction transitions it really made (#525, S14), never ones constructed from the plan: it begins, commits and abandons a
 * transaction on a real native producer against the kfake backend and the receipts the definition judges carry the identity the client held, which is compared here
 * with what the broker's own trace saw the same producer send. A commit the broker refuses (a non-retriable EndTxn error injected before it is applied) is a real
 * failed transition the executor reports and the definition judges, in the three ways a definition can: it expected the refusal, it required the commit to
 * complete, and a refusal that never happened where one was expected.
 */
class ManagedTransactionReceiptTest {
    private static final RuleId REFUSE = new RuleId("refuse-end");
    private static SidecarProcess sidecar;

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }

    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    /** open, begin, one Produce, commit, close. */
    private static PortableScenario experiment(boolean refuse, Outcome commit) {
        var plan = new PlanBuilder();
        plan.add("open-writer", new ActorWorkload.Open("writer"));
        var begin = plan.add("begin", new ActorWorkload.BeginTransaction("writer"));
        var send = plan.add("send", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a")), 30_000));
        var end = plan.add("commit", new ActorWorkload.EndTransaction("writer", true, 30_000, 0));
        var expected = new java.util.ArrayList<>(List.of(new ClientOperationOracle.Expected(begin, Outcome.ACKNOWLEDGED), new ClientOperationOracle.Expected(send, Outcome.ACKNOWLEDGED),
                new ClientOperationOracle.Expected(end, commit)));
        plan.add("close-writer", new ActorWorkload.Close("writer"));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.transactionalProducer("writer", "tx-s14")));
        var steps = new java.util.ArrayList<Step>();
        var assertions = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        if (refuse) {
            // the broker refuses the first EndTxn with PRODUCER_FENCED, which the client surfaces as a fatal, non-retriable error of its commit
            steps.add(new Step.Inject(new FaultRule(REFUSE, new RequestSelector(KafkaApiKey.of(26), Optional.empty(), Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER)),
                    RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KafkaErrorCode.of(90)))));
            assertions.add(new FaultAppliedAssertion(REFUSE, 1));
        }
        steps.add(new Step.StartWorkload());
        steps.add(new Step.AwaitWorkload());
        assertions.add(new ClientOperationOracle(expected));
        return ScenarioBuilder.named("authored.transaction-receipts")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)))
                .steps(steps.toArray(new Step[0])).assertions(assertions.toArray(new studio.goodlabs.kafka.kestrel.domain.assertion.Assertion[0]))
                .deadline(Duration.ofMinutes(5)).buildPortable(workload);
    }

    /** open, begin, one Produce, abandon the producer (attempting an abort first, or not). */
    private static PortableScenario abandonment(boolean attemptAbort) {
        var plan = new PlanBuilder();
        plan.add("open-writer", new ActorWorkload.Open("writer"));
        var begin = plan.add("begin", new ActorWorkload.BeginTransaction("writer"));
        var send = plan.add("send", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a")), 30_000));
        var abandon = plan.add("abandon", new ActorWorkload.AbandonTransaction("writer", attemptAbort, 30_000));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.transactionalProducer("writer", "tx-s14")));
        return ScenarioBuilder.named("authored.transaction-abandonment")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload())
                .assertions(new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(begin, Outcome.ACKNOWLEDGED), new ClientOperationOracle.Expected(send, Outcome.ACKNOWLEDGED),
                        new ClientOperationOracle.Expected(abandon, Outcome.ACKNOWLEDGED))))
                .deadline(Duration.ofMinutes(5)).buildPortable(workload);
    }

    private record Run(ScenarioOutcome outcome, Optional<Evidence> evidence) {}

    private static Run run(PortableScenario definition) throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var request = ExecutionRequest.of(definition).on(new ExecutionTarget("kfake", Map.of("address", sidecar.address())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().preflight(request).refusal()).isEmpty();
            var result = kestrel.scenarios().run(request, Duration.ofMinutes(5));
            return new Run(result.scenario().outcome(), result.judgedEvidence());
        }
    }

    private static String failedAssertions(ScenarioOutcome outcome) {
        return ((ScenarioOutcome.Failed) outcome).assertions().stream().filter(x -> !x.passed()).map(x -> x.assertion() + ": " + x.detail()).toList().toString();
    }

    @Test void theTransitionsTheNativeProducerMadeAreReportedWithTheIdentityItHeldAndThatIdentityIsTheOneTheBrokerSawItSend() throws Exception {
        var run = run(experiment(false, Outcome.ACKNOWLEDGED));
        assertThat(run.outcome()).as("%s", run.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        var evidence = run.evidence().orElseThrow();
        var report = evidence.workload(ClientOperationReport.class);
        var began = (ClientOperationReport.Began) report.find(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.named("begin")).orElseThrow();
        var ended = (ClientOperationReport.Ended) report.find(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.named("commit")).orElseThrow();
        assertThat(began.completed()).isTrue();
        assertThat(ended.completed()).isTrue();
        assertThat(ended.commit()).isTrue();
        assertThat(began.identity()).as("the managed client exposes its identity (the pinned 3.9 series)").isPresent();
        assertThat(ended.identity()).isPresent();
        assertThat(ended.identity().orElseThrow().producerId()).isEqualTo(began.identity().orElseThrow().producerId());
        assertThat(ended.identity().orElseThrow().epoch()).isGreaterThanOrEqualTo(began.identity().orElseThrow().epoch());
        // independent evidence: the Produce the broker observed from that transaction carries the producer id and epoch the client says it held
        var sent = evidence.trace().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast)
                .filter(r -> r.api().value() == 0 && r.producer().filter(p -> p.transactionalId().filter("tx-s14"::equals).isPresent()).isPresent()).toList();
        assertThat(sent).as("the broker observed the transactional Produce").isNotEmpty();
        for (var request : sent) {
            var seen = request.producer().orElseThrow();
            assertThat(seen.producerId()).isEqualTo(began.identity().orElseThrow().producerId());
            assertThat((int) seen.producerEpoch()).isEqualTo(began.identity().orElseThrow().epoch());
        }
    }

    @Test void aCommitTheBrokerRefusedIsAReportedFailedTransitionThatPassesWhereTheDefinitionExpectedTheRefusal() throws Exception {
        var run = run(experiment(true, Outcome.FAILED));
        assertThat(run.outcome()).as("a failed commit is an observation, and here the experiment's point: %s", run.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        var ended = (ClientOperationReport.Ended) run.evidence().orElseThrow().workload(ClientOperationReport.class).find(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.named("commit")).orElseThrow();
        assertThat(ended.completed()).isFalse();
        assertThat(ended.error()).as("the error the native client really saw").contains("ProducerFenced");
        assertThat(ended.identity()).as("a transition that did not complete claims no identity").isEmpty();
    }

    @Test void anAbandonmentReportsWhetherTheClientAttemptedTheAbortAndWhatItSawWithoutJudgingTheAttempt() throws Exception {
        for (boolean attempt : List.of(true, false)) {
            var run = run(abandonment(attempt));
            assertThat(run.outcome()).as("attempt=%s: %s", attempt, run.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            var report = run.evidence().orElseThrow().workload(ClientOperationReport.class);
            var abandoned = (ClientOperationReport.Abandoned) report.find(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.named("abandon")).orElseThrow();
            assertThat(abandoned.abortAttempted()).isEqualTo(attempt);
            assertThat(abandoned.abortError()).as("the abort of a healthy transaction is accepted").isEmpty();
        }
    }

    @Test void theSameRefusedCommitIsTheExperimentsFailedVerdictNotAnExecutorFailureWhereTheDefinitionRequiredItToComplete() throws Exception {
        var run = run(experiment(true, Outcome.ACKNOWLEDGED));
        assertThat(run.outcome()).as("%s", run.outcome()).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedAssertions(run.outcome())).contains("required client operation outcomes").contains("commit").contains("ProducerFenced");
    }

    @Test void aCommitThatCompletedIsTheExperimentsFailedVerdictWhereTheDefinitionExpectedARefusal() throws Exception {
        var run = run(experiment(false, Outcome.FAILED));
        assertThat(run.outcome()).as("%s", run.outcome()).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedAssertions(run.outcome())).contains("required client operation outcomes").contains("commit").contains("completed");
    }
}
