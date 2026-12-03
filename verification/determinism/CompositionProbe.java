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
        var start = new Step.StartWorkload(); var finish = new Step.AwaitWorkload();
        var mutation = new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.DeleteTopic("t");
        var quiet = new Step.Mutate(mutation);
        var active = new Step.Mutate(mutation, Step.MutationTiming.DURING_WORKLOAD);
        check("pre and post workload mutations", problem(quiet, start, finish, quiet), null);
        check("implicit active mutation rejected", problem(start, quiet, finish), "no quiescent boundary");
        check("signal does not establish mutation quiescence", problem(start, new Step.AwaitSignal("go"), quiet, finish), "no quiescent boundary");
        check("nested active mutation rejected", problem(start, new Step.Repeat("r", 2, List.of(quiet), Optional.empty()), finish), "no quiescent boundary");
        check("explicit active mutation admitted", problem(start, active, finish), null);
        check("active mutation without workload rejected", problem(active), "requires the active workload lifecycle");
        check("checkpoint permits quiet mutation", problem(start, new Step.AwaitWorkloadCheckpoint("q"), quiet, new Step.ResumeWorkload("q"), finish), null);
        check("checkpoint rejects active mutation", problem(start, new Step.AwaitWorkloadCheckpoint("q"), active, new Step.ResumeWorkload("q"), finish), "requires the active workload lifecycle");
        var live = new Step.AwaitWorkloadCheckpoint("live", Step.CheckpointMode.LIVE_CONTROL_LANE);
        var resumeLive = new Step.ResumeWorkload("live");
        var waitApplied = new Step.AwaitFaultApplied(late.rule().id(), java.time.Duration.ofSeconds(30));
        check("live checkpoint permits scoped future arming and applied wait", problem(start, live, late, waitApplied, resumeLive, finish), null);
        check("unarmed applied wait refused", problem(start, live, waitApplied, resumeLive, finish), "no causal predecessor");
        check("live checkpoint refuses quiet mutation", problem(start, live, quiet, resumeLive, finish), "no quiescent boundary");
        var unscoped = new Step.Inject(new FaultRule(new RuleId("unscoped"), new RequestSelector(KnownKafkaIds.PRODUCE, Optional.empty(), Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER)), RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(new KafkaErrorCode((short)10))));
        check("live checkpoint refuses unscoped arming", problem(start, live, unscoped, resumeLive, finish), "scoped future-request selector");
        var inner = new Step.Repeat("inner", 100, List.of(new Step.AwaitSignal("go")), Optional.empty());
        var middle = new Step.Repeat("middle", 100, List.of(inner), Optional.empty());
        check("bounded nested expansion", problem(middle), null);
        check("excessive nested expansion refused", problem(new Step.Repeat("outer", 100, List.of(middle), Optional.empty())), "step instances");
        check("two-way barrier cycle", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", x,y), branch("b", y,x))), "cycle in barrier ordering");
        check("three-way partial barrier cycle", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", x,y), branch("b", y,z), branch("c", z,x))), "cycle in barrier ordering");
        check("acyclic barriers", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", x,y), branch("b", x,z), branch("c", y,z))), null);
        check("nested late arm", problem(prepare, w, start, new Step.Conditional("c", c, List.of(wait, late), List.of()), finish), "workload start");
        check("late arm after conditional", problem(prepare, w, start, new Step.Conditional("c", c, List.of(wait), List.of()), late, finish), "workload start");
        check("late arm after repeat", problem(prepare, start, new Step.Repeat("r", 2, List.of(wait), Optional.empty()), late, finish), "workload start");
        check("late arm after parallel", problem(prepare, start, parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", wait, x), branch("b", x)), late, finish), "workload start");
        check("late arm inside conditional", problem(prepare, start, wait, w, new Step.Conditional("c", c, List.of(late), List.of()), finish), "workload start");
        check("exclusive branches", problem(prepare, w, new Step.Conditional("c", c, List.of(), List.of(late)), start, wait, finish), null);
        check("disjoint selector", problem(prepare, w, start, new Step.Conditional("c", c, List.of(wait), List.of()), new Step.Inject(errorOn("elsewhere", "u")), finish), "workload start");
        check("arm before wait", problem(late, prepare, start, wait, finish), null);
        if (java.util.Arrays.stream(Step.JoinPolicy.values()).anyMatch(policy -> policy.name().equals("FAIL_FAST"))) {
            throw new AssertionError("legacy join policy still exposed");
        }
        System.out.println("PASS: removed fail-fast Java policy");
        check("signal does not start traffic", problem(new Step.AwaitSignal("go"), late, start, finish), null);
        check("ordered parallel arming", problem(prepare, parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", late, x), branch("b", x, start, wait)), finish), null);
        check("unordered parallel arming", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", late), branch("b", start)), finish), "conflicting effects");
        var error = new Step.Inject(errorOn("r1", "t"));
        var hold = new Step.Inject(new FaultRule(new RuleId("r1"), produce("t", 1), RequestPhase.BEFORE_APPLY,
                new RuleAction.HoldRequest()));
        var release = new Step.ReleaseHold(new RuleId("r1"));
        check("C74 error and observation", problem(error, prepare, start, wait, finish), null);
        check("C74 actual hold and release", problem(hold, start, release, finish), null);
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
        check("late observation preparation", problem(prepare, start, wait, new Step.PrepareObservation(new RuleId("other"), produce("t", 2)), finish), "workload start");
        check("reawait same evidence", problem(prepare, start, wait, wait, finish), null);
        check("unordered preparation", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", prepare), branch("b", wait))), "no causal predecessor");
        check("barrier ordered preparation", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", x, start, wait), branch("b", prepare, x)), finish), null);
        check("start and finish", problem(start, finish), null);
        check("missing completion", problem(start), "exactly one");
        check("completion before start", problem(finish, start), "certainly after");
        check("duplicate start", problem(start, start, finish), "exactly one");
        check("duplicate finish", problem(start, finish, finish), "exactly one");
        check("await before activation", problem(prepare, wait, start, finish), "StartWorkload");
        check("retained match after completion", problem(prepare, start, finish, wait), null);
        check("conditional activation", problem(w, new Step.Conditional("c", c, List.of(start), List.of()), finish), "mandatory causal path");
        check("unordered activation and completion", problem(parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", start), branch("b", finish))), "conflicting effects");
        check("driver without lifecycle", Steps.workloadProblem(List.of(), true), "explicit StartWorkload");
        check("lifecycle without driver", Steps.workloadProblem(List.of(start, finish), false), "no workload");
        // Host C84/C85 fixtures: only a complete definition declares the lifecycle, not each branch.
        var branches = parallel("both", Step.JoinPolicy.WAIT_ALL, branch("a", offsets("wa", "t")), branch("b", offsets("wb", "t")));
        check("C84 lifecycle outside barrier-ordered branches", problem(w,
                parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", offsets("wa", "t"), x), branch("b", x, offsets("wb", "t"))),
                new Step.Conditional("c", c, List.of(offsets("yes", "t")), List.of()),
                new Step.Repeat("r", 3, List.of(offsets("again", "t")), Optional.empty()), start, new Step.AwaitSignal("ready"), finish), null);
        check("C85 lifecycle outside parallel witnesses", problem(start, new Step.AwaitSignal("produced"), w,
                new Step.Conditional("c", c, List.of(offsets("yes", "t")), List.of(offsets("no", "t"))), branches, finish), null);
        check("duplicate lifecycle introduced by branch helper", problem(start,
                parallel("p", Step.JoinPolicy.WAIT_ALL, branch("a", offsets("wa", "t"), start, finish),
                        branch("b", offsets("wb", "t"), start, finish)), finish), "exactly one");
        for (var preparation : List.of(List.<Step>of(), List.<Step>of(offsets("classic", "t")),
                List.<Step>of(offsets("g", "t"), offsets("g2", "t")))) {
            var complete = new java.util.ArrayList<>(preparation);
            complete.add(start);
            complete.add(finish);
            check("C81/C95-C97 complete lifecycle with " + preparation.size() + " preparation steps", Steps.problem(complete), null);
            check("C81/C95-C97 supplied driver with " + preparation.size() + " preparation steps", Steps.workloadProblem(complete, true), null);
            check("C81/C95-C97 missing lifecycle with " + preparation.size() + " preparation steps", Steps.workloadProblem(preparation, true), "explicit StartWorkload");
        }
        check("no-driver variant with witness remains valid", Steps.workloadProblem(List.of(w), false), null);
        if (failures != 0) System.exit(1);
    }
    private static int failures;
    private static void check(String name, Optional<String> actual, String expected) {
        boolean ok = expected == null ? actual.isEmpty() : actual.filter(s -> s.contains(expected)).isPresent();
        System.out.println((ok ? "PASS: " : "FAIL: ") + name + " => " + actual);
        if (!ok) failures++;
    }
}
