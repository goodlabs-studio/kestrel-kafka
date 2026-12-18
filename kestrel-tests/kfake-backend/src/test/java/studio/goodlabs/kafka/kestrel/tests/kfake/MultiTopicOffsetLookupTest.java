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
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ClientOperationAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * A native offset lookup that addresses a named topic of the cluster (#525, S24f; S17 gap 4). One producer writes one record to the primary topic and two to the second; a direct consumer asks
 * for the latest offset of the second topic, its first offset and the latest offset of the primary topic. Each answer is the definition's statement; every receipt names the topic its lookup
 * addressed, so a client that asks the primary topic for the second's lookup is failed on the offset it reports. The consumer application performs the lookups for real, and the managed
 * executor judges the same experiment.
 */
class MultiTopicOffsetLookupTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static ActorWorkload.Record record(String value) { return new ActorWorkload.Record(new ActorWorkload.Fixed(0), value); }

    private static PortableScenario experiment() {
        var plan = new PlanBuilder();
        plan.operation("open-p", new ActorWorkload.Open("p"));
        plan.operation("send-orders", new ActorWorkload.Produce("p", List.of(record("o-1")), 30_000, TopicRef.primary()));
        plan.operation("send-audit", new ActorWorkload.Produce("p", List.of(record("a-1"), record("a-2")), 30_000, TopicRef.named("audit")));
        plan.operation("close-p", new ActorWorkload.Close("p"));
        plan.operation("open-r", new ActorWorkload.OpenDirectConsumer("r", List.of(new ActorWorkload.DirectPartition(0, 0)), ActorWorkload.ResetPolicy.EARLIEST, 0));
        plan.operation("latest-audit", new ActorWorkload.NativeListOffset("r", 0, -1, 30_000, TopicRef.named("audit"))).expecting(Expect.listOffset(2));
        plan.operation("earliest-audit", new ActorWorkload.NativeListOffset("r", 0, -2, 30_000, TopicRef.named("audit"))).expecting(Expect.listOffset(0));
        plan.operation("latest-orders", new ActorWorkload.NativeListOffset("r", 0, -1, 30_000)).expecting(Expect.listOffset(1));
        plan.operation("close-r", new ActorWorkload.Close("r"));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.producer("p", 1), ActorWorkload.Actor.directConsumer("r")));
        var assertions = new ArrayList<Assertion>();
        assertions.add(ClientOperationAdmission.oracle(workload).orElseThrow());
        plan.assertions("orders").answers().ifPresent(assertions::add);
        return ScenarioBuilder.named("authored.second-topic-offset-lookups")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1), new TopicSpec("audit", 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload())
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

    @Test void lookupsThatNameATopicArePerformedAndJudgedOnThatTopicsOwnOffsetsByTheManagedExecutorAndByTheConsumerClient() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var managed = kestrel.scenarios().run(ExecutionRequest.of(experiment()).on(target(sidecar)).policy(JUDGED).managed(KafkaActorExecutorProvider.REFERENCE), BOUND).scenario().outcome();
            assertThat(managed).as("managed: %s", failed(managed)).isInstanceOf(ScenarioOutcome.Passed.class);
            var performed = bound(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(performed).as("the consumer client: %s", failed(performed)).isInstanceOf(ScenarioOutcome.Passed.class);
        }
    }

    /** Negative control: a client that asks the primary topic and reports the topic it was asked is caught by the offset it reports. */
    @Test void aClientThatAsksAnotherTopicThanItReportsIsFailedOnTheOffsetItReports() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var outcome = bound(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.LISTS_THE_PRIMARY_TOPIC));
            assertThat(outcome).as("%s", failed(outcome)).isInstanceOf(ScenarioOutcome.Failed.class);
        }
    }
}
