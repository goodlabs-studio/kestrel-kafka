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
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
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
 * A leader epoch capture and the epoch lookup it feeds that address a named topic of the cluster (#525, S24f; S17 gap 4), run by the managed executor against kfake. One producer writes one
 * record to the primary topic and two to the second; a wire client captures the epoch of a partition of each and asks each partition's end offset for the epoch it captured. The end offsets
 * are the definition's statement per topic, and each capture's receipt names the topic it addressed, so the lookup of a capture is of that capture's topic and no other.
 */
class MultiTopicLeaderEpochTest {
    private static final Duration BOUND = Duration.ofMinutes(3);

    private static ActorWorkload.Record record(String value) { return new ActorWorkload.Record(new ActorWorkload.Fixed(0), value); }

    private static PortableScenario experiment() {
        var plan = new PlanBuilder();
        plan.operation("open-p", new ActorWorkload.Open("p"));
        plan.operation("send-orders", new ActorWorkload.Produce("p", List.of(record("o-1")), 30_000, TopicRef.primary()));
        plan.operation("send-audit", new ActorWorkload.Produce("p", List.of(record("a-1"), record("a-2")), 30_000, TopicRef.named("audit")));
        plan.operation("close-p", new ActorWorkload.Close("p"));
        // one wire client for each topic: a client keeps the route of one partition leader
        plan.operation("open-wa", new ActorWorkload.Open("wa"));
        var audit = plan.operation("capture-audit", new ActorWorkload.CaptureLeaderEpoch("wa", 0, Optional.empty(), 0, 30_000, TopicRef.named("audit")));
        plan.operation("route-audit", new ActorWorkload.WireConnect("wa", 0, 30_000, "audit"));
        plan.operation("end-audit", new ActorWorkload.EpochEndOffset("wa", 0, audit.ref(), audit.ref(), 30_000)).expecting(Expect.epochEndOffset(2));
        plan.operation("close-wa", new ActorWorkload.Close("wa"));
        plan.operation("open-wo", new ActorWorkload.Open("wo"));
        var orders = plan.operation("capture-orders", new ActorWorkload.CaptureLeaderEpoch("wo", 0, Optional.empty(), 0, 30_000));
        plan.operation("route-orders", new ActorWorkload.WireConnect("wo", 0, 30_000));
        plan.operation("end-orders", new ActorWorkload.EpochEndOffset("wo", 0, orders.ref(), orders.ref(), 30_000)).expecting(Expect.epochEndOffset(1));
        plan.operation("close-wo", new ActorWorkload.Close("wo"));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.producer("p", 1), ActorWorkload.Actor.wire("wa"), ActorWorkload.Actor.wire("wo")));
        var assertions = new ArrayList<Assertion>();
        assertions.add(ClientOperationAdmission.oracle(workload).orElseThrow());
        plan.assertions("orders").answers().ifPresent(assertions::add);
        return ScenarioBuilder.named("authored.second-topic-leader-epoch")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1), new TopicSpec("audit", 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload())
                .assertions(assertions.toArray(Assertion[]::new))
                .deadline(Duration.ofMinutes(5))
                .buildPortable(workload);
    }

    private static String failed(ScenarioOutcome outcome) {
        return outcome instanceof ScenarioOutcome.Failed f ? f.assertions().stream().filter(x -> !x.passed()).map(x -> x.assertion() + ": " + x.detail()).toList().toString() : outcome.toString();
    }

    @Test void aCaptureAndTheLookupItFeedsThatNameATopicArePerformedAndJudgedOnThatTopicsOwnLogByTheManagedExecutor() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var request = ExecutionRequest.of(experiment()).on(new ExecutionTarget("kfake", Map.of("address", sidecar.address())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(KafkaActorExecutorProvider.REFERENCE);
            var outcome = kestrel.scenarios().run(request, BOUND).scenario().outcome();
            assertThat(outcome).as("managed: %s", failed(outcome)).isInstanceOf(ScenarioOutcome.Passed.class);
        }
    }
}
