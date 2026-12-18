// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/**
 * A multi-partition offset commit and fetch that address a named topic of the cluster (#525, S24e; S17 gap 4). One group tool commits two partitions of the second topic and fetches them,
 * and fetches a partition of the primary topic that holds no commit; every receipt names the topic the request addressed, and the evidence of the topics is separate: the committed
 * offsets the engine reads from the broker are per topic. The group client the application is performs the operations for real, and the managed executor judges the same experiment.
 */
class MultiTopicPartitionedOffsetTest {
    private static final String GROUP = "audit-group";
    private static final TopicPartition AUDIT0 = new TopicPartition("audit", 0), AUDIT1 = new TopicPartition("audit", 1), ORDERS0 = new TopicPartition("orders", 0);
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static PortableScenario experiment() {
        var plan = new PlanBuilder();
        var steps = new ArrayList<Step>();
        steps.add(new Step.StartWorkload());
        plan.operation(new ActorWorkload.Open("committer"));
        plan.operation(new ActorWorkload.Checkpoint("ready"));
        steps.add(new Step.AwaitWorkloadCheckpoint("ready", Step.CheckpointMode.QUIESCENT));
        steps.add(new Step.Witness("coordinator-start", new StateRequest(new StateQuery.Topology(Set.of(), Set.of(GROUP)), ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.WHEN_REACHED));
        steps.add(new Step.ResumeWorkload("ready"));
        plan.operation(new ActorWorkload.GroupExchange("committer", ActorWorkload.GroupOperation.DISCOVER, java.util.OptionalLong.empty(), false, 20000, "coordinator-start"))
                .expecting(Expect.wireError(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.GROUP, 0));
        var commit = plan.operation(new ActorWorkload.PartitionedOffsetCommit("committer", List.of(new ActorWorkload.CommitOffset(0, 5), new ActorWorkload.CommitOffset(1, 6)), 20000, TopicRef.named("audit")));
        var fetchAudit = plan.operation(new ActorWorkload.PartitionedOffsetFetch("committer", List.of(0, 1), 20000, TopicRef.named("audit")));
        var fetchOrders = plan.operation(new ActorWorkload.PartitionedOffsetFetch("committer", List.of(0), 20000));
        plan.operation(new ActorWorkload.Close("committer"));
        steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("committed-offsets", new StateRequest(new StateQuery.CommittedOffsets(GROUP, Set.of(AUDIT0, AUDIT1, ORDERS0)), ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.AFTER_WORKLOAD));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.classicGroupWire("committer", GROUP)));
        var assertions = new ArrayList<Assertion>();
        var compiled = plan.assertions("orders");
        compiled.answers().ifPresent(assertions::add);
        compiled.wire().ifPresent(assertions::add);
        compiled.reads().ifPresent(assertions::add);
        assertions.add(new PartitionedOffsetOracle("committer", commit.ref(), List.of(new PartitionOffsetResult(0, 5, 0, false), new PartitionOffsetResult(1, 6, 0, false))));
        assertions.add(new PartitionedOffsetOracle("committer", fetchAudit.ref(), List.of(new PartitionOffsetResult(0, 5, 0, false), new PartitionOffsetResult(1, 6, 0, false))));
        assertions.add(new PartitionedOffsetOracle("committer", fetchOrders.ref(), List.of(new PartitionOffsetResult(0, -1, 0, true))));
        assertions.add(new StateInvariantOracle("the committed offsets are the audit topic's alone", List.of(new StateInvariant.CommittedOffset("committed-offsets", AUDIT0, Comparison.EXACTLY, 5),
                new StateInvariant.CommittedOffset("committed-offsets", AUDIT1, Comparison.EXACTLY, 6), new StateInvariant.CommittedAbsent("committed-offsets", ORDERS0))));
        return ScenarioBuilder.named("authored.second-topic-partitioned-offsets")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 2), new TopicSpec("audit", 2)), KafkaTarget.of(3, 7)))
                .steps(steps.toArray(Step[]::new))
                .assertions(assertions.toArray(Assertion[]::new))
                .deadline(Duration.ofMinutes(5))
                .buildPortable(workload);
    }

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static String failed(ScenarioOutcome outcome) {
        return outcome instanceof ScenarioOutcome.Failed f ? f.assertions().stream().filter(x -> !x.passed()).map(x -> x.assertion() + ": " + x.detail()).toList().toString() : outcome.toString();
    }

    private static ScenarioOutcome bound(Kestrel kestrel, SidecarProcess sidecar, OperationBinding binding) throws Exception {
        return kestrel.scenarios().run(ExecutionRequest.of(experiment()).on(target(sidecar)).policy(JUDGED).operations(binding), BOUND).scenario().outcome();
    }

    @Test void aCommitAndAFetchThatNameATopicArePerformedAndJudgedOnTheTopicsOwnEvidenceByTheManagedExecutorAndByTheGroupClient() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var managed = kestrel.scenarios().run(ExecutionRequest.of(experiment()).on(target(sidecar)).policy(JUDGED).managed(KafkaActorExecutorProvider.REFERENCE), BOUND).scenario().outcome();
            assertThat(managed).as("managed: %s", failed(managed)).isInstanceOf(ScenarioOutcome.Passed.class);
            var performed = bound(kestrel, sidecar, new GroupClientBinding(GroupClientBinding.Defect.NONE));
            assertThat(performed).as("the group client: %s", failed(performed)).isInstanceOf(ScenarioOutcome.Passed.class);
        }
    }

    /** Negative control: a client that commits to the primary topic and reports the topic it was asked is caught by the committed offsets the engine reads from the broker, per topic. */
    @Test void aClientThatCommitsToAnotherTopicThanItReportsIsFailedOnTheBrokersOwnCommittedOffsets() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var outcome = bound(kestrel, sidecar, new GroupClientBinding(GroupClientBinding.Defect.COMMITS_THE_PRIMARY_TOPIC));
            assertThat(outcome).as("%s", failed(outcome)).isInstanceOf(ScenarioOutcome.Failed.class);
            assertThat(failed(outcome)).contains("the committed offsets are the audit topic's alone");
        }
    }

    @Test void aClientThatReportsNothingOfTheExchangesIsInvalidNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var outcome = bound(kestrel, sidecar, new GroupClientBinding(GroupClientBinding.Defect.FORGETS_TO_REPORT_EXCHANGES));
            assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }
}
