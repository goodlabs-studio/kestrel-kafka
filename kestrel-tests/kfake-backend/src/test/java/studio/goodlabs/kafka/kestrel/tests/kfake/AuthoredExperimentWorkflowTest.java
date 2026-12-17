// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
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
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

/**
 * The shortest experiment a consumer authors when no catalogue revision states what it wants: a typed plan of operations, each stated beside what it
 * must show ({@code Operation.expecting}), one fault, and a witness of the log. It runs with the managed executor, so the author writes no workload
 * code; the same definition is what a remote client sends. The definition holds no expectation inside a request: what the experiment requires is
 * the statement beside the operation, and what the send did is a receipt the engine judges.
 */
class AuthoredExperimentWorkflowTest {
    private static final TopicPartition PARTITION = new TopicPartition("orders", 0);
    private static SidecarProcess sidecar;

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }

    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    // --8<-- [start:author-experiment]
    private static PortableScenario producerRecovers() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        // an operation and what it must show, written together: the record is acknowledged, after the client retried the refused first attempt
        plan.operation("send-order", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "order-1")), 30_000))
                .expecting(Expect.acknowledged());
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.producer("writer", 1)));

        var notLeader = Faults.failBeforeApply(new RuleId("not-leader-once"), Selectors.produce("orders", 0).nth(1).build(),
                KnownKafkaIds.NOT_LEADER_OR_FOLLOWER);
        return ScenarioBuilder.named("orders.producer-recovers-from-not-leader")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.Inject(notLeader), new Step.StartWorkload(), new Step.AwaitWorkload(),
                        Step.Witness.of("log", new StateQuery.LogRead(PARTITION, 16, ReadIsolation.READ_UNCOMMITTED), Step.WitnessTiming.AFTER_WORKLOAD).step())
                .assertions(new FaultAppliedAssertion(new RuleId("not-leader-once"), 1),
                        new LogValuesOracle("log", PARTITION, List.of("order-1"), Set.of()))
                .assertions(plan.assertions("orders")) // the statements written beside the operations, compiled into the definition's assertions
                .deadline(Duration.ofMinutes(5))
                .buildPortable(workload);
    }
    // --8<-- [end:author-experiment]

    @Test void anAuthoredExperimentRunsWithTheManagedExecutorAndPassesOnTheEvidenceTheEngineWitnessed() throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var request = ExecutionRequest.of(producerRecovers()).on(new ExecutionTarget("kfake", Map.of("address", sidecar.address())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE))
                    .managed(KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().preflight(request).canProceed()).isTrue();
            var result = kestrel.scenarios().run(request, Duration.ofMinutes(5));
            assertThat(result.scenario().outcome()).as("%s", result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        }
    }
}
