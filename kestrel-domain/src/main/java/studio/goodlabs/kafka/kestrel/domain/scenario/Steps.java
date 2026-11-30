// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/**
 * What can be said about a list of steps without running it (D8-02): its shape, its bounds, and the rules that make a
 * composition mean one thing. A definition that breaks one is refused before any backend is asked, so the run never
 * has to decide what a race, a dangling reference or an unbounded loop was meant to do.
 */
public final class Steps {

    /** The deepest nesting of composite steps. */
    public static final int MAX_DEPTH = 8;

    /** The most steps (composites and their parts counted) a scenario may have. */
    public static final int MAX_STEPS = 500;

    private static final Pattern SEGMENT = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    private Steps() {}

    /** Names that are a segment of a step's path (branches, composites, barriers): short, with no dot or space. */
    static void segment(String what, String name) {
        Objects.requireNonNull(name, "name");
        if (!SEGMENT.matcher(name).matches()) {
            throw new IllegalArgumentException(what + " needs a name of 1 to 64 letters, digits, '_' or '-': '" + name + "'");
        }
    }

    /** What the steps need of a backend: the union of what each needs (composition itself needs nothing). */
    static Set<CapabilityId> requiredBy(List<Step> steps) {
        Set<CapabilityId> ids = new LinkedHashSet<>();
        for (Step step : steps) {
            ids.addAll(step.requiredCapabilities());
        }
        return Set.copyOf(ids);
    }

    /** Every step in declaration order, composites before their parts. */
    public static List<Step> flatten(List<Step> steps) {
        List<Step> all = new ArrayList<>();
        for (Step step : steps) {
            all.add(step);
            all.addAll(flatten(children(step)));
        }
        return all;
    }

    /** The steps directly inside a composite, in declaration order (the arms of a conditional, every branch). */
    public static List<Step> children(Step step) {
        if (step instanceof Step.Parallel parallel) {
            return parallel.branches().stream().flatMap(branch -> branch.steps().stream()).toList();
        } else if (step instanceof Step.Conditional conditional) {
            List<Step> both = new ArrayList<>(conditional.then());
            both.addAll(conditional.otherwise());
            return both;
        } else if (step instanceof Step.Repeat repeat) {
            return repeat.body();
        }
        return List.of();
    }

    /** The stable name of a step's kind, for reports. */
    public static String kind(Step step) {
        if (step instanceof Step.WaitFor) {
            return "wait-for";
        } else if (step instanceof Step.Inject) {
            return "inject";
        } else if (step instanceof Step.ReleaseHold) {
            return "release-hold";
        } else if (step instanceof Step.Mutate) {
            return "mutate";
        } else if (step instanceof Step.Witness) {
            return "witness";
        } else if (step instanceof Step.Parallel) {
            return "parallel";
        } else if (step instanceof Step.Conditional) {
            return "conditional";
        } else if (step instanceof Step.Repeat) {
            return "repeat";
        } else if (step instanceof Step.Barrier) {
            return "barrier";
        } else if (step instanceof Step.AwaitSignal) {
            return "await-signal";
        }
        return step.getClass().getSimpleName();
    }

    /** Whether one request could satisfy both selectors: the same API, and topics and partitions that are not disjoint. */
    public static boolean canSelectSameRequest(RequestSelector a, RequestSelector b) {
        if (!a.api().equals(b.api())) {
            return false;
        }
        if (a.topic().isPresent() && b.topic().isPresent() && !a.topic().equals(b.topic())) {
            return false;
        }
        return a.partition().isEmpty() || b.partition().isEmpty() || a.partition().equals(b.partition());
    }

    // ---- rules over a whole definition ------------------------------------------------------------------------------

    /**
     * Why the steps cannot be run as written, or empty. The rules: bounded depth and size; a rule is armed once and never
     * inside a repetition; a barrier is reached by two or more branches of one parallel step, once each, at the top level of
     * the branch, with acyclic ordering; a condition reads a witness an earlier step of its own path certainly took; a hold is released only by a
     * step certainly after its arming; and a rule armed after a potentially preceding WaitFor for a request it can select,
     * or in a sibling branch of one, is a race. "Certainly" means on every path that reaches the step: the arm of a conditional that may not run, a sibling
     * branch, and a witness deferred until the workload has finished never count.
     */
    public static Optional<String> problem(List<Step> steps) {
        List<Step> all = flatten(steps);
        if (all.size() > MAX_STEPS) {
            return Optional.of("the scenario has " + all.size() + " steps, more than " + MAX_STEPS);
        }
        Checker checker = new Checker();
        for (Step step : all) {
            if (step instanceof Step.Inject inject && (inject.rule().action() instanceof RuleAction.HoldRequest
                    || inject.rule().action() instanceof RuleAction.WithholdResponse)) {
                checker.holdIds.add(inject.rule().id().value());
            }
        }
        checker.sequence(steps, new Path(Set.of(), Set.of(), Set.of()), 0, null);
        return checker.problem == null ? ScenarioCausality.problem(steps) : Optional.of(checker.problem);
    }

    /** What earlier steps certainly established, and which requests they may have awaited. */
    private record Path(Set<String> witnesses, Set<String> holds, Set<RequestSelector> awaited) {
        Path with(Set<String> moreWitnesses, Set<String> moreHolds) {
            Set<String> w = new HashSet<>(witnesses);
            w.addAll(moreWitnesses);
            Set<String> h = new HashSet<>(holds);
            h.addAll(moreHolds);
            return new Path(w, h, awaited);
        }

        Path afterAwaiting(RequestSelector selector) {
            Set<RequestSelector> next = new HashSet<>(awaited);
            next.add(selector);
            return new Path(witnesses, holds, next);
        }
    }

    private static final class Checker {
        String problem;
        final Map<String, Integer> rules = new HashMap<>();
        final Set<String> witnessNames = new HashSet<>();
        /** The rules armed as a hold anywhere in the steps. */
        final Set<String> holdIds = new HashSet<>();

        void fail(String text) {
            if (problem == null) {
                problem = text;
            }
        }

        /** Checks a sequence from {@code start} and returns what it certainly did. {@code repeat}: the enclosing repetition. */
        Path sequence(List<Step> steps, Path start, int depth, String repeat) {
            Path path = start;
            for (Step step : steps) {
                if (problem != null) {
                    return path;
                }
                path = one(step, path, depth, repeat);
            }
            return path;
        }

        Path one(Step step, Path path, int depth, String repeat) {
            if (step instanceof Step.WaitFor waitFor) {
                return path.afterAwaiting(waitFor.selector());
            } else if (step instanceof Step.Inject inject) {
                String id = inject.rule().id().value();
                if (path.awaited().stream().anyMatch(selector -> canSelectSameRequest(selector, inject.rule().selector()))) {
                    fail("rule " + id + " is armed after the scenario already awaited a request it can select: "
                            + "which request the rule counts would be a race. Arm the rule before the WaitFor");
                }
                if (repeat != null) {
                    fail("repetition " + repeat + " arms rule " + id + ": a rule is armed once, so a repetition cannot contain an Inject");
                }
                if (rules.merge(id, 1, Integer::sum) > 1) {
                    fail("rule " + id + " is armed twice: a rule id names one arming");
                }
                boolean hold = inject.rule().action() instanceof RuleAction.HoldRequest
                        || inject.rule().action() instanceof RuleAction.WithholdResponse;
                return hold ? path.with(Set.of(), Set.of(id)) : path;
            } else if (step instanceof Step.ReleaseHold release) {
                if (repeat != null) {
                    fail("repetition " + repeat + " releases rule " + release.rule() + ": a hold is released once, so a repetition cannot contain a ReleaseHold");
                }
                // A release of a rule that is not a hold at all is the runner's to refuse; here, a hold released out of order.
                if (holdIds.contains(release.rule().value()) && !path.holds().contains(release.rule().value())) {
                    fail("a step releases rule " + release.rule() + " but is not certainly after the step that arms it as a hold: "
                            + "it is armed in a sibling branch or on a path that may not run, so there may be nothing to release");
                }
                return path;
            } else if (step instanceof Step.Witness witness) {
                if (!witnessNames.add(witness.name())) {
                    fail("witness " + witness.name() + " is taken twice: the later record would hide the earlier one, "
                            + "so an assertion could not say which state it read");
                }
                if (witness.timing() == Step.WitnessTiming.AFTER_WORKLOAD) {
                    if (repeat != null) {
                        fail("repetition " + repeat + " defers witness " + witness.name() + " (AFTER_WORKLOAD): a deferred witness is taken once");
                    }
                    return path;
                }
                return path.with(Set.of(witness.name()), Set.of());
            } else if (step instanceof Step.Parallel parallel) {
                return parallel(parallel, path, depth, repeat);
            } else if (step instanceof Step.Conditional conditional) {
                if (depth + 1 > MAX_DEPTH) {
                    fail("conditional " + conditional.name() + " is nested deeper than " + MAX_DEPTH);
                    return path;
                }
                requireWitnesses("conditional " + conditional.name(), conditional.condition(), path);
                Path then = sequence(conditional.then(), path, depth + 1, repeat);
                Path otherwise = sequence(conditional.otherwise(), path, depth + 1, repeat);
                Set<String> witnesses = new HashSet<>(then.witnesses());
                witnesses.retainAll(otherwise.witnesses());
                Set<String> holds = new HashSet<>(then.holds());
                holds.retainAll(otherwise.holds());
                Set<RequestSelector> awaited = new HashSet<>(then.awaited());
                awaited.addAll(otherwise.awaited());
                return new Path(witnesses, holds, awaited);
            } else if (step instanceof Step.Repeat repetition) {
                if (depth + 1 > MAX_DEPTH) {
                    fail("repetition " + repetition.name() + " is nested deeper than " + MAX_DEPTH);
                    return path;
                }
                Path after = sequence(repetition.body(), path, depth + 1, repetition.name());
                repetition.until().ifPresent(until -> requireWitnesses("repetition " + repetition.name(), until, after));
                return after;
            } else if (step instanceof Step.Barrier barrier) {
                fail("barrier " + barrier.name() + " is outside a parallel step: it needs the branches of one to wait for");
                return path;
            }
            return path;
        }

        void requireWitnesses(String who, Condition condition, Path path) {
            for (String witness : condition.witnesses()) {
                if (!path.witnesses().contains(witness)) {
                    fail(who + " reads witness " + witness + " and no earlier step of its path certainly took it (a witness taken "
                            + "in a sibling branch, on a path that may not run, or deferred until the workload has finished is not one)");
                }
            }
        }

        Path parallel(Step.Parallel parallel, Path path, int depth, String repeat) {
            if (depth + 1 > MAX_DEPTH) {
                fail("parallel " + parallel.name() + " is nested deeper than " + MAX_DEPTH);
                return path;
            }
            // Barriers: top level of a branch, once there, shared by two or more branches.
            Map<String, Integer> parties = new TreeMap<>();
            Map<String, Set<String>> successors = new TreeMap<>();
            for (Step.Branch branch : parallel.branches()) {
                Set<String> seen = new HashSet<>();
                String previous = null;
                for (Step step : branch.steps()) {
                    if (step instanceof Step.Barrier barrier) {
                        String name = barrier.name();
                        if (!seen.add(name)) {
                            fail("barrier " + name + " appears in branch " + branch.name() + " of " + parallel.name()
                                    + " more than once: a branch reaches a barrier once");
                        }
                        successors.computeIfAbsent(name, ignored -> new TreeSet<>());
                        if (previous != null) {
                            successors.get(previous).add(name);
                        }
                        previous = name;
                    }
                }
                for (Step nested : flatten(branch.steps())) {
                    if (nested instanceof Step.Barrier barrier && branch.steps().stream().noneMatch(top -> top == nested)) {
                        fail("barrier " + barrier.name() + " in branch " + branch.name() + " of " + parallel.name()
                                + " is not at the top level of the branch: a branch that does not reach it would leave the others waiting");
                    }
                }
                seen.forEach(name -> parties.merge(name, 1, Integer::sum));
            }
            parties.forEach((name, count) -> {
                if (count < 2) {
                    fail("barrier " + name + " is reached by one branch of " + parallel.name()
                            + ": a barrier needs at least two branches to wait for each other");
                }
            });
            // A branch cannot arrive at its next barrier until its previous barrier has released.
            // Even with partial participation, a cycle in those dependencies can never release.
            if (barrierCycle(successors)) {
                fail("parallel " + parallel.name() + " has a cycle in barrier ordering: its branches cannot all arrive");
            }
            Set<String> witnesses = new HashSet<>();
            Set<String> holds = new HashSet<>();
            Set<RequestSelector> awaited = new HashSet<>(path.awaited());
            for (Step.Branch branch : parallel.branches()) {
                // Each branch starts from what was certain before the step; a sibling's work is not certain to it.
                Path end = sequence(branch.steps().stream().filter(step -> !(step instanceof Step.Barrier)).toList(), path, depth + 1, repeat);
                witnesses.addAll(end.witnesses());
                holds.addAll(end.holds());
                awaited.addAll(end.awaited());
            }
            Path established = path.with(witnesses, holds);
            return new Path(established.witnesses(), established.holds(), awaited);
        }
    }

    /** Topological elimination of the barrier dependency graph (including barriers shared by only some branches). */
    private static boolean barrierCycle(Map<String, Set<String>> successors) {
        Map<String, Integer> incoming = new TreeMap<>();
        successors.keySet().forEach(name -> incoming.put(name, 0));
        successors.values().forEach(next -> next.forEach(name -> incoming.merge(name, 1, Integer::sum)));
        ArrayDeque<String> ready = new ArrayDeque<>();
        incoming.forEach((name, count) -> {
            if (count == 0) {
                ready.add(name);
            }
        });
        int visited = 0;
        while (!ready.isEmpty()) {
            visited++;
            for (String next : successors.get(ready.remove())) {
                if (incoming.merge(next, -1, Integer::sum) == 0) {
                    ready.add(next);
                }
            }
        }
        return visited != successors.size();
    }

    // ---- fragment expansion -------------------------------------------------------------------------------------------

    /** The step with every name, rule id, topic and group passed through {@code text}; nothing else is touched. */
    public static Step map(Step step, UnaryOperator<String> text) {
        if (step instanceof Step.WaitFor wait) {
            return new Step.WaitFor(selector(wait.selector(), text));
        } else if (step instanceof Step.Inject inject) {
            FaultRule rule = inject.rule();
            return new Step.Inject(new FaultRule(new RuleId(text.apply(rule.id().value())), selector(rule.selector(), text), rule.phase(), rule.action()));
        } else if (step instanceof Step.ReleaseHold release) {
            return new Step.ReleaseHold(new RuleId(text.apply(release.rule().value())));
        } else if (step instanceof Step.Mutate mutate) {
            return new Step.Mutate(mutation(mutate.mutation(), text));
        } else if (step instanceof Step.Witness witness) {
            return new Step.Witness(text.apply(witness.name()),
                    new StateRequest(query(witness.request().query(), text), witness.request().minimum()), witness.timing());
        } else if (step instanceof Step.Parallel parallel) {
            return new Step.Parallel(text.apply(parallel.name()),
                    parallel.branches().stream().map(branch -> new Step.Branch(text.apply(branch.name()), map(branch.steps(), text))).toList(),
                    parallel.policy());
        } else if (step instanceof Step.Conditional conditional) {
            return new Step.Conditional(text.apply(conditional.name()), conditional.condition().map(text),
                    map(conditional.then(), text), map(conditional.otherwise(), text));
        } else if (step instanceof Step.Repeat repeat) {
            return new Step.Repeat(text.apply(repeat.name()), repeat.maxIterations(), map(repeat.body(), text),
                    repeat.until().map(condition -> condition.map(text)));
        } else if (step instanceof Step.Barrier barrier) {
            return new Step.Barrier(text.apply(barrier.name()));
        } else if (step instanceof Step.AwaitSignal signal) {
            return new Step.AwaitSignal(text.apply(signal.name()));
        }
        return step;
    }

    /** {@link #map(Step, UnaryOperator)} over a list. */
    public static List<Step> map(List<Step> steps, UnaryOperator<String> text) {
        return steps.stream().map(step -> map(step, text)).toList();
    }

    private static ClusterMutation mutation(ClusterMutation mutation, UnaryOperator<String> text) {
        if (mutation instanceof ClusterMutation.CreateTopic create) {
            return new ClusterMutation.CreateTopic(
                    new TopicSpec(text.apply(create.topic().name()), create.topic().partitions(), create.topic().configs()));
        } else if (mutation instanceof ClusterMutation.DeleteTopic delete) {
            return new ClusterMutation.DeleteTopic(text.apply(delete.topic()));
        } else if (mutation instanceof ClusterMutation.ExpandPartitions expand) {
            return new ClusterMutation.ExpandPartitions(text.apply(expand.topic()), expand.partitions());
        } else if (mutation instanceof ClusterMutation.MoveLeader move) {
            return new ClusterMutation.MoveLeader(
                    new TopicPartition(text.apply(move.partition().topic()), move.partition().partition()), move.newLeader());
        } else if (mutation instanceof ClusterMutation.AdvanceLogStart advance) {
            return new ClusterMutation.AdvanceLogStart(
                    new TopicPartition(text.apply(advance.partition().topic()), advance.partition().partition()), advance.offset());
        }
        return mutation;
    }

    private static RequestSelector selector(RequestSelector selector, UnaryOperator<String> text) {
        return new RequestSelector(selector.api(), selector.topic().map(text), selector.partition(),
                selector.group().map(text), selector.occurrence());
    }

    private static StateQuery query(StateQuery query, UnaryOperator<String> text) {
        if (query instanceof StateQuery.CommittedOffsets committed) {
            return new StateQuery.CommittedOffsets(text.apply(committed.group()), partitions(committed.partitions(), text));
        } else if (query instanceof StateQuery.PartitionOffsets offsets) {
            return new StateQuery.PartitionOffsets(partitions(offsets.partitions(), text));
        } else if (query instanceof StateQuery.LogRead read) {
            return new StateQuery.LogRead(new TopicPartition(text.apply(read.partition().topic()), read.partition().partition()),
                    read.maxRecords(), read.isolation());
        } else if (query instanceof StateQuery.GroupState group) {
            return new StateQuery.GroupState(text.apply(group.group()));
        }
        return query;
    }

    private static Set<TopicPartition> partitions(Set<TopicPartition> partitions, UnaryOperator<String> text) {
        Set<TopicPartition> mapped = new HashSet<>();
        for (TopicPartition partition : partitions) {
            mapped.add(new TopicPartition(text.apply(partition.topic()), partition.partition()));
        }
        return mapped;
    }
}
