// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

public class CompositionProbe {
    private static RequestSelector produce(String topic, int nth) {
        return RequestSelector.of(KnownKafkaIds.PRODUCE, topic, 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    private static FaultRule errorOn(String id, String topic) {
        return new FaultRule(new RuleId(id), produce(topic, 1), RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(new KafkaErrorCode((short) 10)));
    }

    private static Step.Witness offsets(String name, String topic) {
        return new Step.Witness(name, StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(new TopicPartition(topic, 0)))),
                Step.WitnessTiming.WHEN_REACHED);
    }

    private static Step.Branch branch(String name, Step... steps) {
        return new Step.Branch(name, List.of(steps));
    }

    private static Step.Parallel parallel(String name, Step.JoinPolicy policy, Step.Branch... branches) {
        return new Step.Parallel(name, List.of(branches), policy);
    }

    private static Optional<String> problem(Step... steps) {
        return Steps.problem(List.of(steps));
    }

    public static void main(String[] args) {
        var x = new Step.Barrier("x"); var y = new Step.Barrier("y"); var z = new Step.Barrier("z");
        var prepare = new Step.PrepareObservation(new RuleId("obs"), produce("t", 1)); var wait = new Step.AwaitObservation(prepare.id()); var late = new Step.Inject(errorOn("late", "t"));
        var w = offsets("w", "t"); var c = new Condition.WitnessAnswered("w");
        check("two-way barrier cycle", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", x,y), branch("b", y,x))), "cycle in barrier ordering");
        check("three-way partial barrier cycle", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", x,y), branch("b", y,z), branch("c", z,x))), "cycle in barrier ordering");
        check("acyclic barriers", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", x,y), branch("b", x,z), branch("c", y,z))), null);
        check("nested late arm", problem(prepare, w, new Step.Conditional("c", c, List.of(wait, late), List.of())), "workload start");
        check("late arm after conditional", problem(prepare, w, new Step.Conditional("c", c, List.of(wait), List.of()), late), "workload start");
        check("late arm after repeat", problem(prepare, new Step.Repeat("r", 2, List.of(wait), Optional.empty()), late), "workload start");
        check("late arm after parallel", problem(prepare, parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", wait, x), branch("b", x)), late), "workload start");
        check("late arm inside conditional", problem(prepare, wait, w, new Step.Conditional("c", c, List.of(late), List.of())), "workload start");
        check("exclusive branches", problem(prepare, w, new Step.Conditional("c", c, List.of(wait), List.of(late))), null);
        check("disjoint selector", problem(prepare, w, new Step.Conditional("c", c, List.of(wait), List.of()), new Step.Inject(errorOn("elsewhere", "u"))), "workload start");
        check("arm before wait", problem(late, prepare, wait), null);
        check("fail-fast cannot define the set of outcomes", problem(parallel("p", Step.JoinPolicy.FAIL_FAST, branch("a", offsets("a", "t")), branch("b", offsets("b", "t")))), "FAIL_FAST");
        check("arm after signal", problem(new Step.AwaitSignal("go"), late), "workload start");
        check("ordered parallel arming", problem(prepare, parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", late, x), branch("b", x, wait))), null);
        check("unordered parallel arming", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", late), branch("b", new Step.AwaitSignal("go")))), "conflicting effects");
        var error = new Step.Inject(errorOn("r1", "t"));
        var hold = new Step.Inject(new FaultRule(new RuleId("r1"), produce("t", 1), RequestPhase.BEFORE_APPLY,
                new RuleAction.HoldRequest()));
        var release = new Step.ReleaseHold(new RuleId("r1"));
        check("C74 error and observation", problem(error, prepare, wait), null);
        check("C74 actual hold and release", problem(hold, release), null);
        check("C74 unarmed release", problem(release), "no earlier step armed as a hold");
        check("C74 non-hold release", problem(error, release), "no earlier step armed as a hold");
        check("C74 release before arm", problem(release, hold), "not certainly after");
        var ids = Steps.requiredBy(List.of(hold, release));
        Set<CapabilityId> expected = Set.of(new CapabilityId("fault.arming"),
                new CapabilityId("fault.before-apply.hold.api-0.signal"), new CapabilityId("observation.events"),
                new CapabilityId("observation.event.request-observed"), new CapabilityId("observation.event.fault-applied"));
        check("C74 hold capability derivation", ids.containsAll(expected) ? Optional.empty() : Optional.of("missing: " + expected), null);
        check("await without preparation", problem(wait), "no causal predecessor");
        check("await before preparation", problem(wait, prepare), "no causal predecessor");
        check("repeat preparation", problem(new Step.Repeat("r", 2, List.of(prepare), Optional.empty())), "repetition");
        check("id collision", problem(new Step.Inject(errorOn("obs", "t")), prepare), "twice");
        check("conditional preparation not definite", problem(w, new Step.Conditional("c", c, List.of(prepare), List.of()), wait), "no causal predecessor");
        check("late observation preparation", problem(prepare, wait, new Step.PrepareObservation(new RuleId("other"), produce("t", 2))), "workload start");
        check("reawait same evidence", problem(prepare, wait, wait), null);
        check("unordered preparation", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", prepare), branch("b", wait))), "no causal predecessor");
        check("barrier ordered preparation", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", x, wait), branch("b", prepare, x))), null);
        if (failures != 0) System.exit(1);
    }
    private static int failures;
    private static void check(String name, Optional<String> actual, String expected) {
        boolean ok = expected == null ? actual.isEmpty() : actual.filter(s -> s.contains(expected)).isPresent();
        System.out.println((ok ? "PASS: " : "FAIL: ") + name + " => " + actual);
        if (!ok) failures++;
    }
}
