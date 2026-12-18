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
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * A native transactional client whose initialization runs beside queued work reports what that initialization really did (#525, S23, owner decision of the holistic API
 * review): a cluster that refuses {@code InitProducerId} is an observed failure of the client's operation, a failed {@code Began} receipt that the definition then
 * judges, and never an automatic infrastructure failure of the executor. The initialization is deferred (the plan begins a transaction, queues records and reaches a
 * checkpoint), so the failure surfaces at the first action that needs the identity, which used to end the run as an executor failure instead of the experiment's verdict.
 * The same run is judged both ways: a definition that expects the failed begin passes, one that requires it to complete fails on that obligation by name.
 */
class ManagedDeferredInitFailureTest {
    private static final RuleId REFUSE = new RuleId("refuse-init");
    private static SidecarProcess sidecar;

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }

    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    /** open, begin (deferred by the queued work and the checkpoint), queue, checkpoint, abandon, with the first InitProducerId refused with a fatal, non-retriable error. */
    private static PortableScenario experiment(Outcome begin) {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        plan.operation("begin", new ActorWorkload.BeginTransaction("writer")).expecting(begin == Outcome.FAILED ? Expect.failed() : Expect.acknowledged());
        plan.operation("queue", new ActorWorkload.QueueProduce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a"))));
        plan.operation("held", new ActorWorkload.Checkpoint("held"));
        plan.operation("settle-queue", new ActorWorkload.AwaitAcks("writer", 30_000)).expecting(Expect.failed());
        plan.operation("abandon", new ActorWorkload.AbandonTransaction("writer", false, 30_000)).expecting(Expect.acknowledged());
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.transactionalProducer("writer", "tx-s23")));
        // the cluster refuses the first InitProducerId with TRANSACTIONAL_ID_AUTHORIZATION_FAILED, which the client surfaces as a fatal error of initTransactions
        var refuse = new Step.Inject(new FaultRule(REFUSE, new RequestSelector(KafkaApiKey.of(22), Optional.empty(), Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KafkaErrorCode.of(53))));
        return ScenarioBuilder.named("authored.deferred-init-failure")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)))
                .steps(refuse, new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("held", Step.CheckpointMode.LIVE_CONTROL_LANE), new Step.ResumeWorkload("held"), new Step.AwaitWorkload())
                .assertions(new FaultAppliedAssertion(REFUSE, 1), plan.assertions("orders").clientOperations().orElseThrow())
                .deadline(Duration.ofMinutes(5)).buildPortable(workload);
    }

    private static ScenarioOutcome run(PortableScenario definition) throws Exception {
        return perform(definition).scenario().outcome();
    }

    private static studio.goodlabs.kafka.kestrel.api.RunHandle.Result<?> perform(PortableScenario definition) throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var request = ExecutionRequest.of(definition).on(new ExecutionTarget("kfake", Map.of("address", sidecar.address())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().preflight(request).canProceed()).isTrue();
            return kestrel.scenarios().run(request, Duration.ofMinutes(5));
        }
    }

    private static String failedAssertions(ScenarioOutcome outcome) {
        return ((ScenarioOutcome.Failed) outcome).assertions().stream().filter(x -> !x.passed()).map(x -> x.assertion() + ": " + x.detail()).toList().toString();
    }

    @Test void aDeferredInitializationTheClusterRefusedIsAFailedBeganReceiptAndPassesWhereTheDefinitionExpectedItToFail() throws Exception {
        var outcome = run(experiment(Outcome.FAILED));
        assertThat(outcome).as("an observed client failure is typed evidence judged against the definition, not an infrastructure failure: %s", outcome).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test void theRecordQueuedBesideAnInitializationTheClusterRefusedIsAFailedAcknowledgementOfTheAwaitThatNeverAttemptedIt() throws Exception {
        var result = perform(experiment(Outcome.FAILED));
        assertThat(result.scenario().outcome()).as("%s", result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        var receipts = result.judgedEvidence().orElseThrow().workload(studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.class).receipts();
        // one receipt for the await, the one every send has (S23): the record it drained, with its topic, and the error that says it was never attempted
        var drained = receipts.stream().filter(r -> r instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced).map(r -> (studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced) r).toList();
        assertThat(drained).hasSize(1);
        assertThat(drained.get(0).acks()).hasSize(1);
        var ack = drained.get(0).acks().get(0);
        assertThat(ack.topic()).isEqualTo("orders");
        assertThat(ack.value()).isEqualTo("a");
        assertThat(ack.acknowledged()).isFalse();
        assertThat(ack.attempted()).as("the record was never attempted, which the receipt states as a field").isFalse();
        assertThat(ack.error()).isNotEmpty();
    }

    @Test void theSameRefusalIsTheExperimentsFailedVerdictNotAnExecutorFailureWhereTheDefinitionRequiredTheBeginToComplete() throws Exception {
        var outcome = run(experiment(Outcome.ACKNOWLEDGED));
        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedAssertions(outcome)).contains("required client operation outcomes").contains("begin");
    }
}
