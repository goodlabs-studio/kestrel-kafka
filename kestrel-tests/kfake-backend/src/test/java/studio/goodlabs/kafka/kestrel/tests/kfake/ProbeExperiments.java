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
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.CountOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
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
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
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
        plan.operation("open-probe", new ActorWorkload.Open("probe"));
        var probe = plan.operation("probe-versions", new ActorWorkload.ProbeApiVersions("probe", List.of(18), 20_000));
        plan.operation("done", new ActorWorkload.Checkpoint("done"));
        plan.operation("close-probe", new ActorWorkload.Close("probe"));
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.wire("probe")));
        return ScenarioBuilder.named("probe.api-versions").cluster(cluster())
                .steps(offsets("start", Step.WitnessTiming.WHEN_REACHED), new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("done"), offsets("end", Step.WitnessTiming.WHEN_REACHED),
                        new Step.ResumeWorkload("done"), new Step.AwaitWorkload())
                .assertions(new NegotiatedVersionsOracle("probe", probe.ref(), "start", "end", 18, 0))
                .deadline(Duration.ofMinutes(2)).buildPortable(workload);
    }

    /**
     * The same operation twice on two independent namespaces, once with an unknown flexible-version body tag, for two cells: Produce v9 on the partition leader and ApiVersions v3 on a
     * fresh connection. Each leg establishes its own transactional identity and group enrolment. The probe's own receipt says what the legs answered; independent evidence says that the
     * legs were performed: the log of each Produce topic holds the record its leg wrote (read committed), and the broker saw exactly four InitProducerId requests.
     */
    static PortableScenario protocolProbe() {
        var tag = new UnknownBodyTag(65_000, "unknown-extension".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var plan = new PlanBuilder();
        plan.operation("open-probe", new ActorWorkload.Open("probe"));
        var produce = new ActorWorkload.ProtocolProbePair("probe", 0, 9, ActorWorkload.ProbeRoute.LEADER, "plain-produce", "tagged-produce", tag, 20_000);
        var versions = new ActorWorkload.ProtocolProbePair("probe", 18, 3, ActorWorkload.ProbeRoute.CONNECTION_LOCAL, "plain-versions", "tagged-versions", tag, 20_000);
        var produceRef = plan.operation("probe-produce", produce);
        var versionsRef = plan.operation("probe-versions", versions);
        plan.operation("close-probe", new ActorWorkload.Close("probe"));
        var topics = List.of(new TopicSpec("plain-produce", 1), new TopicSpec("tagged-produce", 1), new TopicSpec("plain-versions", 1), new TopicSpec("tagged-versions", 1));
        var workload = plan.build("plain-produce", List.of(ActorWorkload.Actor.wire("probe")));
        workload.validateTopics(topics);
        var anchor = new TopicPartition("plain-produce", 0);
        var steps = new java.util.ArrayList<Step>();
        steps.add(new Step.Witness("before", new StateRequest(new StateQuery.PartitionOffsets(Set.of(anchor)), ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.WHEN_REACHED));
        steps.add(new Step.StartWorkload());
        steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("after", new StateRequest(new StateQuery.PartitionOffsets(Set.of(anchor)), ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.AFTER_WORKLOAD));
        var assertions = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        assertions.add(new ProtocolProbeOracle(produce.expectation(), produceRef.ref()));
        assertions.add(new ProtocolProbeOracle(versions.expectation(), versionsRef.ref()));
        for (var topic : List.of("plain-produce", "tagged-produce", "plain-versions", "tagged-versions")) {
            var partition = new TopicPartition(topic, 0);
            steps.add(new Step.Witness("log-" + topic, StateRequest.unordered(new StateQuery.LogRead(partition, 8, ReadIsolation.READ_COMMITTED)), Step.WitnessTiming.AFTER_WORKLOAD));
            assertions.add(new LogValuesOracle("log-" + topic, partition, topic.endsWith("-produce") ? List.of("probe-" + topic) : List.of(), Set.of()));
        }
        assertions.add(new CountOracle(KafkaApiKey.of(22), CountOracle.Target.REQUESTS, Comparison.EXACTLY, 4, "before", "after"));
        return ScenarioBuilder.named("probe.protocol-probe-pair").cluster(new ClusterSpecification(1, topics, KafkaTarget.of(3, 7)))
                .steps(steps.toArray(Step[]::new)).assertions(assertions.toArray(studio.goodlabs.kafka.kestrel.domain.assertion.Assertion[]::new))
                .deadline(Duration.ofMinutes(3)).buildPortable(workload);
    }

    /** One paired probe cell of any API, version, route and tag: what an application is asked, to show that a cell it does not build is refused and never run as another operation. */
    static PortableScenario protocolProbeCell(int api, int version, ActorWorkload.ProbeRoute route, long tagId) {
        var tag = new UnknownBodyTag(tagId, "unknown-extension".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var pair = new ActorWorkload.ProtocolProbePair("probe", api, version, route, "plain-cell", "tagged-cell", tag, 20_000);
        var plan = new PlanBuilder();
        plan.operation("open-probe", new ActorWorkload.Open("probe"));
        var ref = plan.operation("probe-cell", pair);
        plan.operation("close-probe", new ActorWorkload.Close("probe"));
        var topics = List.of(new TopicSpec("plain-cell", 1), new TopicSpec("tagged-cell", 1));
        var workload = plan.build("plain-cell", List.of(ActorWorkload.Actor.wire("probe")));
        workload.validateTopics(topics);
        return ScenarioBuilder.named("probe.protocol-probe-cell").cluster(new ClusterSpecification(1, topics, KafkaTarget.of(3, 7)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload()).assertions(new ProtocolProbeOracle(pair.expectation(), ref.ref())).deadline(Duration.ofMinutes(3)).buildPortable(workload);
    }

    /** A connection to the leader sends one exact Produce v7 while a fault gives its response a throttle, and reports the throttle the response carried. */
    static PortableScenario throttle() { return throttle(ActorWorkload.ThrottleApi.PRODUCE); }

    /**
     * The same operation for each API of the exact throttle probe (Produce v7, Fetch v12, Metadata v12): a fault gives the response of that one API a throttle and the connection
     * reports the throttle its response carried. What was performed is shown independently of the receipt by the attributable patched response (the broker applied the rule to a
     * response of this API at the exact version), and for Produce also by the record in the log.
     */
    static PortableScenario throttle(ActorWorkload.ThrottleApi api) {
        int key = switch (api) { case PRODUCE -> 0; case FETCH -> 1; case METADATA -> 3; };
        int version = api == ActorWorkload.ThrottleApi.PRODUCE ? 7 : 12;
        String name = api.name().toLowerCase(java.util.Locale.ROOT);
        var rule = new RuleId("throttle-" + name);
        var plan = new PlanBuilder();
        plan.operation("open-probe", new ActorWorkload.Open("probe"));
        plan.operation("connect-probe", new ActorWorkload.WireConnect("probe", 0, 20_000));
        plan.operation("armed", new ActorWorkload.Checkpoint("armed"));
        plan.operation("probe-throttle", new ActorWorkload.WireThrottleProbe("probe", api, 0, version, api == ActorWorkload.ThrottleApi.PRODUCE ? "t" + THROTTLE_MILLIS : "", 20_000)).expecting(Expect.throttle(THROTTLE_MILLIS));
        plan.operation("applied", new ActorWorkload.Checkpoint("applied"));
        plan.operation("close-probe", new ActorWorkload.Close("probe"));
        var workload = plan.build(TOPIC, List.of(ActorWorkload.Actor.wire("probe")));
        // a Metadata request is selected by the topic it names; a partition request by the partition it addresses
        var selector = new RequestSelector(KafkaApiKey.of(key), Optional.of(TOPIC), api == ActorWorkload.ThrottleApi.METADATA ? Optional.empty() : Optional.of(0), new Occurrence(1, OccurrenceScope.CLUSTER));
        var inject = new Step.Inject(new FaultRule(rule, selector, RequestPhase.BEFORE_SEND, new RuleAction.PatchResponse(List.of(new ResponsePatch.SetThrottle(THROTTLE_MILLIS)))));
        var steps = new java.util.ArrayList<Step>(List.of(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("armed"), offsets("before", Step.WitnessTiming.WHEN_REACHED), inject, new Step.ResumeWorkload("armed"),
                new Step.AwaitWorkloadCheckpoint("applied"), offsets("after", Step.WitnessTiming.WHEN_REACHED), new Step.ResumeWorkload("applied"), new Step.AwaitWorkload()));
        var assertions = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        assertions.add(new AppliedResponseOracle(rule, KafkaApiKey.of(key), P, "before", "after", 0, OptionalInt.of(version)));
        if (api == ActorWorkload.ThrottleApi.PRODUCE) {
            steps.add(new Step.Witness("log", StateRequest.unordered(new StateQuery.LogRead(P, 3, ReadIsolation.READ_UNCOMMITTED)), Step.WitnessTiming.AFTER_WORKLOAD));
            assertions.add(new LogValuesOracle("log", P, List.of("t" + THROTTLE_MILLIS), Set.of()));
        }
        assertions.add(plan.assertions(TOPIC).answers().orElseThrow());
        return ScenarioBuilder.named("probe.throttle-" + name).cluster(cluster())
                .steps(steps.toArray(Step[]::new)).assertions(assertions.toArray(studio.goodlabs.kafka.kestrel.domain.assertion.Assertion[]::new))
                .deadline(Duration.ofMinutes(2)).buildPortable(workload);
    }
}
