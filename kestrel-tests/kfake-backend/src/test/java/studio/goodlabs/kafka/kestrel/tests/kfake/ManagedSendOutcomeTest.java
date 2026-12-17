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
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.Statement;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import org.junit.jupiter.api.Tag;

/**
 * Managed and consumer-bound execution report a failed send the same way (#525, S13): as a receipt the definition then judges. The managed executor used to
 * require a successful send before it recorded its receipt, so a failed send ended the run as an executor failure instead of the experiment's verdict. Here the
 * managed executor performs a real send that the broker refuses (a non-retriable error injected on the first Produce) and the same run is judged three ways:
 * a definition that expects the first send to fail passes, one that requires it to be acknowledged fails on that obligation, and one that expects the second send
 * to fail, which was acknowledged, fails too. The independent log evidence is the same in all three and is judged beside the receipt, never instead of it.
 */
@Tag("slice:S13")
class ManagedSendOutcomeTest {
    private static final TopicPartition P = new TopicPartition("orders", 0);
    private static final RuleId REFUSE = new RuleId("refuse-first");
    private static SidecarProcess sidecar;

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }

    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    private static Statement ended(Outcome outcome) { return outcome == Outcome.FAILED ? Expect.failed() : Expect.acknowledged(); }

    private static PortableScenario experiment(Outcome first, Outcome second) {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        plan.operation("send-a", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a")), 30_000)).expecting(ended(first));
        plan.operation("send-b", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "b")), 30_000)).expecting(ended(second));
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.producer("writer", 1)));
        // the broker refuses the first Produce with a non-retriable error (TOPIC_AUTHORIZATION_FAILED), so the client sees it fail and the second is acknowledged
        var refuse = new Step.Inject(new FaultRule(REFUSE, RequestSelector.of(KafkaApiKey.of(0), "orders", 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KafkaErrorCode.of(29))));
        return ScenarioBuilder.named("authored.send-outcomes")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)))
                .steps(refuse, new Step.StartWorkload(), new Step.AwaitWorkload(),
                        Step.Witness.of("log", new StateQuery.LogRead(P, 16, studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED), Step.WitnessTiming.AFTER_WORKLOAD).step())
                .assertions(new FaultAppliedAssertion(REFUSE, 1), new LogValuesOracle("log", P, List.of("b"), Set.of("a")),
                        plan.assertions("orders").clientOperations().orElseThrow())
                .deadline(Duration.ofMinutes(5))
                .buildPortable(workload);
    }

    private static ScenarioOutcome run(PortableScenario definition) throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var request = ExecutionRequest.of(definition).on(new ExecutionTarget("kfake", Map.of("address", sidecar.address())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().preflight(request).canProceed()).isTrue();
            return kestrel.scenarios().run(request, Duration.ofMinutes(5)).scenario().outcome();
        }
    }

    private static String failedAssertions(ScenarioOutcome outcome) {
        return ((ScenarioOutcome.Failed) outcome).assertions().stream().filter(x -> !x.passed()).map(x -> x.assertion() + ": " + x.detail()).toList().toString();
    }

    @Test void aSendTheBrokerRefusedIsReportedAsAReceiptAndPassesWhereTheDefinitionExpectedItToFail() throws Exception {
        var outcome = run(experiment(Outcome.FAILED, Outcome.ACKNOWLEDGED));
        assertThat(outcome).as("a failed send is an observation, and here the experiment's point: %s", outcome).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test void theSameFailedSendIsTheExperimentsFailedVerdictNotAnExecutorFailureWhereTheDefinitionRequiredAnAcknowledgement() throws Exception {
        var outcome = run(experiment(Outcome.ACKNOWLEDGED, Outcome.ACKNOWLEDGED));
        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedAssertions(outcome)).contains("required client operation outcomes").contains("send-a");
    }

    @Test void anAcknowledgedSendIsTheExperimentsFailedVerdictWhereTheDefinitionExpectedItToFail() throws Exception {
        var outcome = run(experiment(Outcome.FAILED, Outcome.FAILED));
        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedAssertions(outcome)).contains("required client operation outcomes").contains("send-b").contains("acknowledged");
    }
}
