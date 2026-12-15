// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.Preflight;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochHistoryOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

/**
 * Author an experiment with stable action ids through the public model (#525, S5): the plan names its actions, the assertion names the
 * actions it judges, and an action added later leaves every reference where it was. The definition is judged without a backend.
 */
class AuthoredPlanWorkflowTest {
    private static final TopicPartition PARTITION = new TopicPartition("orders", 0);

    // --8<-- [start:author-ids]
    /** A reusable sequence with parameters: the actor's view of the leader epoch, optionally an increment after an earlier capture. */
    private static ActionRef epochProbe(PlanBuilder.Scope scope, Optional<ActionRef> prior, int increment) {
        return scope.operation("capture", new ActorWorkload.CaptureLeaderEpoch("probe", 0, prior, increment, 20_000)).ref();
    }

    private static PortableScenario experiment(boolean withWarmUp) {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        if (withWarmUp) plan.operation("warm-up", new ActorWorkload.Metadata("writer")); // added later: no reference moves
        // what the send must have done is stated where it is added: here, that the record was acknowledged
        plan.operation("write-a", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a")), 30_000)).expecting(Expect.acknowledged());
        plan.operation("open-probe", new ActorWorkload.Open("probe"));
        ActionRef before = epochProbe(plan.scoped("old"), Optional.empty(), 0);
        plan.operation("pause-old", new ActorWorkload.Checkpoint("old-epoch"));
        ActionRef after = epochProbe(plan.scoped("new"), Optional.of(before), 1);
        plan.operation("pause-new", new ActorWorkload.Checkpoint("new-epoch"));
        plan.operation("close-probe", new ActorWorkload.Close("probe"));
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.producer("writer", 1), ActorWorkload.Actor.wire("probe")));

        var move = new Step.Mutate(new ClusterMutation.MoveLeader(PARTITION, new BrokerId(0)));
        return ScenarioBuilder.named("authored.leader-epoch-history")
                .cluster(new ClusterSpecification(2, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)))
                .steps(move, new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("old-epoch"),
                        Step.Witness.of("old", new StateQuery.Topology(Set.of("orders"), Set.of()), Step.WitnessTiming.WHEN_REACHED).step(), move,
                        new Step.ResumeWorkload("old-epoch"), new Step.AwaitWorkloadCheckpoint("new-epoch"),
                        Step.Witness.of("new", new StateQuery.Topology(Set.of("orders"), Set.of()), Step.WitnessTiming.WHEN_REACHED).step(),
                        new Step.ResumeWorkload("new-epoch"), new Step.AwaitWorkload(),
                        Step.Witness.of("final", new StateQuery.Topology(Set.of("orders"), Set.of()), Step.WitnessTiming.AFTER_WORKLOAD).step(),
                        Step.Witness.of("log", new StateQuery.LogRead(PARTITION, 16, studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED),
                                Step.WitnessTiming.AFTER_WORKLOAD).step())
                .assertions(new LeaderEpochHistoryOracle("probe", PARTITION, before, after, "old", "new", "final", 0, 4),
                        new LogValuesOracle("log", PARTITION, List.of("a"), Set.of()))
                .assertions(plan.assertions("orders"))
                .deadline(Duration.ofMinutes(5))
                .buildPortable(workload);
    }
    // --8<-- [end:author-ids]

    @Test void aDefinitionWithNamedActionsIsJudgedWithoutABackendAndAnInsertedActionLeavesItsReferencesWhereTheyWere() throws Exception {
        try (var kestrel = Kestrel.builder().sharedRegistry(BackendRegistry.of(List.of())).build()) {
            var plain = experiment(false);
            var inserted = experiment(true);
            for (var definition : List.of(plain, inserted)) {
                var request = ExecutionRequest.of(definition).on(ExecutionTarget.of("kfake"))
                        .external(studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding.actors(
                                studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile.undeclared(),
                                new studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding("go-client", List.of())));
                var preflight = kestrel.scenarios().preflight(request);
                assertThat(preflight.definition().status()).as(preflight.definition().diagnostics().toString()).isEqualTo(Preflight.Status.ESTABLISHED);
            }
            var history = (LeaderEpochHistoryOracle) plain.scenario().assertions().get(0);
            assertThat(inserted.scenario().assertions().get(0)).as("the judgement names the same two actions").isEqualTo(history);
            assertThat(inserted.actorPlan().orElseThrow().resolve(history.afterCapture()))
                    .isEqualTo(plain.actorPlan().orElseThrow().resolve(history.afterCapture()));
            assertThat(inserted.actorPlan().orElseThrow().actions()).hasSize(plain.actorPlan().orElseThrow().actions().size() + 1);
        }
    }

    @Test void anOperationThatMustBeJudgedAndStatesNothingIsRefusedBeforeTheDefinitionIsAssembled() {
        var plan = new PlanBuilder();
        plan.operation("open-reader", new ActorWorkload.Open("reader"));
        plan.operation("read", new ActorWorkload.ReadValuesWindow(0, studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED, 4_000));
        plan.operation("close-reader", new ActorWorkload.Close("reader"));
        assertThatThrownBy(() -> plan.assertions("orders")).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'read'").hasMessageContaining("observed only");
    }

    @Test void aReferenceToAnActionOfAnotherKindIsRefusedWhenThePlanIsBuilt() {
        var plan = new PlanBuilder();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        plan.operation("write-a", new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a")), 30_000));
        plan.operation("open-probe", new ActorWorkload.Open("probe"));
        plan.operation("connect", new ActorWorkload.WireConnect("probe", 0, 20_000));
        var notACapture = ActionRef.of("write-a");
        plan.operation("ask", new ActorWorkload.EpochEndOffset("probe",0,notACapture,notACapture,20_000));
        plan.operation("close-probe", new ActorWorkload.Close("probe"));
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        assertThatThrownBy(() -> plan.build("orders", List.of(ActorWorkload.Actor.producer("writer", 1), ActorWorkload.Actor.wire("probe"))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("references 'write-a'").hasMessageContaining("CaptureLeaderEpoch");
    }
}
