// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.AppliedResponseOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NegotiatedVersionsOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/**
 * Hand-authored experiments for the operation families no catalogue recipe states alone (#525, S21): the ApiVersions probe and the exact throttle probe. They are held here, in
 * tests, and are not registered in the catalogue: a qualification of the family claims nothing for the recipes that also use it. The Go submission loads the same definitions
 * from {@code contracts/equivalence/definitions} (the Java test writes them when {@code KESTREL_UPDATE_EQUIVALENCE} is set and otherwise requires the file to be what it builds).
 */
final class ProbeExperiments {
    private ProbeExperiments() {}

    static final String TOPIC = "orders";
    private static final TopicPartition P = new TopicPartition(TOPIC, 0);
    private static final int THROTTLE_MILLIS = 1234;

    private static Step.Witness offsets(String name, Step.WitnessTiming timing) {
        return new Step.Witness(name, new StateRequest(new StateQuery.PartitionOffsets(Set.of(P)), ConsistencyGuarantee.AT_LEAST_FRONTIER), timing);
    }

    private static ClusterSpecification cluster() { return new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)); }

    /** A connection asks the broker which versions of ApiVersions it advertises, and the broker's own record of the requests says which version the connection actually sent. */
    static PortableScenario apiVersions() {
        var plan = new PlanBuilder();
        plan.add("open-probe", new ActorWorkload.Open("probe"));
        var probe = plan.add("probe-versions", new ActorWorkload.ProbeApiVersions("probe", List.of(18), 20_000));
        plan.add("done", new ActorWorkload.Checkpoint("done"));
        plan.add("close-probe", new ActorWorkload.Close("probe"));
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.wire("probe")));
        return ScenarioBuilder.named("probe.api-versions").cluster(cluster())
                .steps(offsets("start", Step.WitnessTiming.WHEN_REACHED), new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("done"), offsets("end", Step.WitnessTiming.WHEN_REACHED),
                        new Step.ResumeWorkload("done"), new Step.AwaitWorkload())
                .assertions(new NegotiatedVersionsOracle("probe", probe, "start", "end", 18, 0))
                .deadline(Duration.ofMinutes(2)).buildPortable(workload);
    }

    /** A connection to the leader sends one exact Produce v7 while a fault gives its response a throttle, and reports the throttle the response carried. */
    static PortableScenario throttle() {
        var rule = new RuleId("throttle-produce");
        var plan = new PlanBuilder();
        plan.add("open-probe", new ActorWorkload.Open("probe"));
        plan.add("connect-probe", new ActorWorkload.WireConnect("probe", 0, 20_000));
        plan.add("armed", new ActorWorkload.Checkpoint("armed"));
        var probe = plan.add("probe-throttle", new ActorWorkload.WireThrottleProbe("probe", ActorWorkload.ThrottleApi.PRODUCE, 0, 7, "t" + THROTTLE_MILLIS, 20_000));
        plan.add("applied", new ActorWorkload.Checkpoint("applied"));
        plan.add("close-probe", new ActorWorkload.Close("probe"));
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.wire("probe")));
        var selector = new RequestSelector(KafkaApiKey.of(0), Optional.of(TOPIC), Optional.of(0), new Occurrence(1, OccurrenceScope.CLUSTER));
        var inject = new Step.Inject(new FaultRule(rule, selector, RequestPhase.BEFORE_SEND, new RuleAction.PatchResponse(List.of(new ResponsePatch.SetThrottle(THROTTLE_MILLIS)))));
        return ScenarioBuilder.named("probe.throttle-produce").cluster(cluster())
                .steps(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("armed"), offsets("before", Step.WitnessTiming.WHEN_REACHED), inject, new Step.ResumeWorkload("armed"),
                        new Step.AwaitWorkloadCheckpoint("applied"), offsets("after", Step.WitnessTiming.WHEN_REACHED), new Step.ResumeWorkload("applied"), new Step.AwaitWorkload(),
                        new Step.Witness("log", StateRequest.unordered(new StateQuery.LogRead(P, 3, ReadIsolation.READ_UNCOMMITTED)), Step.WitnessTiming.AFTER_WORKLOAD))
                .assertions(new AppliedResponseOracle(rule, KafkaApiKey.of(0), P, "before", "after", 0, OptionalInt.of(7)),
                        new LogValuesOracle("log", P, List.of("t" + THROTTLE_MILLIS), Set.of()),
                        new ActionAnswerOracle(List.of(new ActionAnswerOracle.Throttle(probe, OptionalInt.of(THROTTLE_MILLIS)))))
                .deadline(Duration.ofMinutes(2)).buildPortable(workload);
    }
}
