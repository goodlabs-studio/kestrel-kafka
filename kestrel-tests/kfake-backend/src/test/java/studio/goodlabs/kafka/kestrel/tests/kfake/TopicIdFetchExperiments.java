// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Actor;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;

/**
 * The hand-authored experiment of the Fetch addressed by an identity the application finds itself (Fetch v16, #616), held in tests and not registered in the catalogue: the operation
 * family is qualified by what ran. Its only catalogue user ({@code fetch.triggered-leader-move} 4) is refused independently of it, so nothing is claimed for that recipe. A wire actor
 * of the team's application asks the cluster for the identity of the topic itself and Fetches the partition by it; the broker's own evidence says what the request was (version,
 * broker, identity) and what it answered, the cluster's own topology says which identity the topic holds, and the receipt the application reports is held to both.
 */
final class TopicIdFetchExperiments {
    private TopicIdFetchExperiments() {}

    static final String TOPIC = "orders";
    private static final TopicPartition P = new TopicPartition(TOPIC, 0);
    /** A leader epoch no partition has reached: the broker answers UNKNOWN_LEADER_EPOCH (75) to a Fetch that names it. */
    static final int FUTURE_EPOCH = 1_000_000;

    private static Step.Witness layout(String name) { return new Step.Witness(name, new StateRequest(new StateQuery.Topology(Set.of(TOPIC), Set.of()), ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.WHEN_REACHED); }
    private static Step.Witness offset(String name) { return new Step.Witness(name, new StateRequest(new StateQuery.PartitionOffsets(Set.of(P)), ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.WHEN_REACHED); }

    /**
     * Three records are written; the wire actor then Fetches partition 0 by the identity it asked the cluster for, with no leader epoch (the broker answers none) and again with an epoch the
     * partition has not reached (UNKNOWN_LEADER_EPOCH). Each Fetch is the only Fetch in the window the evidence is read over.
     */
    static PortableScenario applicationResolvedFetch() { return applicationResolvedFetch(OptionalLong.empty()); }

    /** The same plan whose first assertion states a high watermark, which a Fetch v16 receipt never reports: the definition is refused when it is built. */
    static PortableScenario applicationResolvedFetch(OptionalLong statedWatermark) {
        var plan = new PlanBuilder();
        var steps = new ArrayList<Step>(List.of(new Step.StartWorkload()));
        var assertions = new ArrayList<Assertion>();
        plan.operation("open-writer", new ActorWorkload.Open("writer"));
        plan.operation("write", new ActorWorkload.Produce("writer", List.of("first", "second", "third").stream().map(v -> new ActorWorkload.Record(new ActorWorkload.Fixed(0), v)).toList(), 30_000)).expecting(Expect.acknowledged());
        plan.operation("close-writer", new ActorWorkload.Close("writer"));
        plan.operation("open-reader", new ActorWorkload.Open("reader"));
        plan.operation("connect-reader", new ActorWorkload.WireConnect("reader", 0, 10_000));
        checkpoint(plan, steps, "ready", layout("topology"), offset("start"));
        var current = plan.operation("fetch-current", new ActorWorkload.WirePartitionRead("reader", 0, ActorWorkload.PartitionReadOperation.FETCH, 16, -1, 10_000)).expecting(Expect.wireError(ActorWireReport.Kind.PARTITION_READ, 0));
        checkpoint(plan, steps, "read", offset("read"));
        assertions.add(new TopicIdFetchOracle("reader", current.ref(), P, "topology", "topology", "start", "read", 0, statedWatermark, false, ""));
        var future = plan.operation("fetch-future-epoch", new ActorWorkload.WirePartitionRead("reader", 0, ActorWorkload.PartitionReadOperation.FETCH, 16, FUTURE_EPOCH, 10_000)).expecting(Expect.wireError(ActorWireReport.Kind.PARTITION_READ, 75));
        checkpoint(plan, steps, "fenced", offset("fenced"));
        assertions.add(new TopicIdFetchOracle("reader", future.ref(), P, "topology", "topology", "read", "fenced", 75, OptionalLong.empty(), false, ""));
        plan.operation("close-reader", new ActorWorkload.Close("reader"));
        steps.add(new Step.AwaitWorkload());
        var compiled = plan.assertions(TOPIC);
        compiled.answers().ifPresent(assertions::add);
        compiled.wire().ifPresent(assertions::add);
        compiled.clientOperations().ifPresent(assertions::add);
        var workload = plan.build(TOPIC, List.of(Actor.producer("writer", 1), Actor.wire("reader")));
        return ScenarioBuilder.named("authored.topic-id-fetch-v16")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)))
                .steps(steps.toArray(Step[]::new)).assertions(assertions.toArray(Assertion[]::new)).deadline(Duration.ofMinutes(3)).buildPortable(workload);
    }

    private static void checkpoint(PlanBuilder plan, List<Step> steps, String name, Step.Witness... witnesses) {
        plan.operation(new ActorWorkload.Checkpoint(name));
        steps.add(new Step.AwaitWorkloadCheckpoint(name));
        steps.addAll(List.of(witnesses));
        steps.add(new Step.ResumeWorkload(name));
    }
}
