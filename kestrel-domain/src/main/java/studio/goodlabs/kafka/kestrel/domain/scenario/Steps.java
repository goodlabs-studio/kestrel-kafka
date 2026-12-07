// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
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

    /** A single maximal repeat of a maximal definition fits; multiplicative expansions must also fit. */
    public static final int MAX_EXPANDED_STEPS = MAX_STEPS * Step.Repeat.MAX_ITERATIONS;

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

    /** A new live-checkpoint permission, distinct from the previously supported pre-start pending selector. */
    public static boolean hasLivePendingFetch(List<Step> steps) {
        boolean live=false;
        for (Step step:steps) {
            if(step instanceof Step.AwaitWorkloadCheckpoint c) live=c.mode()==Step.CheckpointMode.LIVE_CONTROL_LANE;
            else if(step instanceof Step.ResumeWorkload) live=false;
            else if(live && flatten(List.of(step)).stream().anyMatch(s->s instanceof Step.Inject i && i.rule().selector().includePending() && i.liveScoped())) return true;
        }
        return false;
    }

    /** A broker-only response hold is a separately negotiated live permission. */
    public static boolean hasLiveBrokerFetchHold(List<Step> steps) {
        boolean live=false;
        for(Step step:steps) {
            if(step instanceof Step.AwaitWorkloadCheckpoint c) live=c.mode()==Step.CheckpointMode.LIVE_CONTROL_LANE;
            else if(step instanceof Step.ResumeWorkload) live=false;
            else if(live && flatten(List.of(step)).stream().anyMatch(s->s instanceof Step.Inject i && i.liveBrokerFetchHold())) return true;
        }
        return false;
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
        if (step instanceof Step.StartWorkload) {
            return "start-workload";
        } else if (step instanceof Step.AwaitWorkload) {
            return "await-workload";
        } else if (step instanceof Step.AwaitWorkloadCheckpoint) {
            return "await-workload-checkpoint";
        } else if (step instanceof Step.ResumeWorkload) {
            return "resume-workload";
        } else if (step instanceof Step.PrepareObservation) {
            return "prepare-observation";
        } else if (step instanceof Step.AwaitObservation) {
            return "await-observation";
        } else if (step instanceof Step.Inject) {
            return "inject";
        } else if (step instanceof Step.AwaitHold) {
            return "await-hold";
        } else if (step instanceof Step.AwaitIncrementalFetch) {
            return "await-incremental-fetch";
        } else if (step instanceof Step.AwaitFaultMatched) {
            return "await-fault-matched";
        } else if (step instanceof Step.AwaitFaultApplied) {
            return "await-fault-applied";
        } else if (step instanceof Step.DisarmFault) {
            return "disarm-fault";
        } else if (step instanceof Step.ReleaseHold) {
            return "release-hold";
        } else if (step instanceof Step.Mutate mutate) {
            return mutate.timing() == Step.MutationTiming.DURING_WORKLOAD ? "mutate-during-workload" : "mutate";
        } else if(step instanceof Step.PlaceGroupAwayFromShare){
            return "place-group-away-from-share";
        } else if (step instanceof Step.PlaceTransactionCoordinator) {
            return "place-transaction-coordinator";
        } else if (step instanceof Step.PlaceGroupCoordinator) {
            return "place-group-coordinator";
        } else if (step instanceof Step.AwaitPartitionProgress) {
            return "await-partition-progress";
        } else if (step instanceof Step.AwaitConnectionRejection) {
            return "await-connection-rejection";
        } else if (step instanceof Step.AwaitGroupEmpty) {
            return "await-group-empty";
        } else if (step instanceof Step.AwaitTransactionExpiry) {
            return "await-transaction-expiry";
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
     * the branch, with acyclic ordering; a condition reads a witness a causal predecessor certainly took; a hold is released only by a
     * step certainly after its arming; an observation is awaited only after definite preparation; and a rule armed after possible workload startup, or unordered with it, is a race. "Certainly" means on every path that reaches the step: the arm of a conditional that may not run, an unordered sibling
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
                if(inject.rule().action() instanceof RuleAction.WithholdResponse) checker.responseHoldIds.add(inject.rule().id().value());
                if(inject.rule().action() instanceof RuleAction.WithholdResponse retained && retained.releaseAfter().isEmpty() && retained.retainOnPeerClose().isPresent() && retained.replaceWithSnapshot().isEmpty() && inject.rule().selector().occurrence().times()==1)checker.retainedResponseHolds.add(inject.rule().id().value());
                if(inject.rule().action() instanceof RuleAction.WithholdResponse withhold && withhold.releaseAfter().isEmpty() && withhold.retainOnPeerClose().isEmpty() && withhold.replaceWithSnapshot().isEmpty() && inject.rule().selector().occurrence().times()==1) checker.discardableResponseHolds.add(inject.rule().id().value());
            }
        }
        checker.sequence(steps, new Path(Set.of(), Set.of(), Set.of(), Set.of()), 0, null);
        if (checker.problem != null) return Optional.of(checker.problem);
        if (expandedSize(steps) > MAX_EXPANDED_STEPS) {
            return Optional.of("the scenario can expand to more than " + MAX_EXPANDED_STEPS + " step instances");
        }
        return ScenarioCausality.problem(steps);
    }

    /** Counts both arms of a conditional (both may be declared), saturating at the first rejected size. */
    private static long expandedSize(List<Step> steps) {
        long size = 0;
        for (Step step : steps) {
            long descendants = expandedSize(children(step));
            if (step instanceof Step.Repeat repeat) descendants *= repeat.maxIterations();
            size += 1 + descendants;
            if (size > MAX_EXPANDED_STEPS) return MAX_EXPANDED_STEPS + 1L;
        }
        return size;
    }

    /** Mandatory checkpoint names, in execution order, for a validated selected scenario. */
    public static List<String> workloadCheckpoints(List<Step> steps) {
        return steps.stream().filter(Step.AwaitWorkloadCheckpoint.class::isInstance)
                .map(Step.AwaitWorkloadCheckpoint.class::cast).map(Step.AwaitWorkloadCheckpoint::name).toList();
    }

    /** Complete-scenario check: workload availability must agree with the explicitly declared lifecycle. */
    public static Optional<String> workloadProblem(List<Step> steps, boolean supplied) {
        boolean starts = flatten(steps).stream().anyMatch(Step.StartWorkload.class::isInstance);
        if (starts != supplied) {
            return Optional.of(supplied ? "a supplied workload requires explicit StartWorkload and AwaitWorkload steps"
                    : "StartWorkload requires a supplied workload (no workload)");
        }
        return Optional.empty();
    }

    /** Facts established on every path that reaches this step. */
    private record Path(Set<String> witnesses, Set<String> holds, Set<String> observations, Set<String> faults) {
        Path with(Set<String> moreWitnesses, Set<String> moreHolds) {
            Set<String> w = new HashSet<>(witnesses);
            w.addAll(moreWitnesses);
            Set<String> h = new HashSet<>(holds);
            h.addAll(moreHolds);
            return new Path(w, h, observations, faults);
        }

        Path armed(String id) {
            Set<String> next = new HashSet<>(faults); next.add(id);
            return new Path(witnesses, holds, observations, next);
        }

        Path prepared(String id) {
            Set<String> next = new HashSet<>(observations);
            next.add(id);
            return new Path(witnesses, holds, next, faults);
        }
    }

    private static final class Checker {
        String problem;
        final Map<String, Integer> rules = new HashMap<>();
        final Set<String> witnessNames = new HashSet<>();
        /** The rules armed as a hold anywhere in the steps. */
        final Set<String> holdIds = new HashSet<>();
        final Set<String> responseHoldIds = new HashSet<>();
        final Set<String> disarmed = new HashSet<>();
        final Set<String> discardableResponseHolds = new HashSet<>(),retainedResponseHolds=new HashSet<>();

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
            if (step instanceof Step.StartWorkload || step instanceof Step.AwaitWorkload) {
                if (repeat != null) fail("repetition " + repeat + " contains a workload lifecycle step: it must execute once");
                return path;
            } else if (step instanceof Step.PrepareObservation prepare) {
                String id = prepare.id().value();
                if (repeat != null) {
                    fail("repetition " + repeat + " prepares observation " + id + ": a rule is armed once");
                }
                if (rules.merge(id, 1, Integer::sum) > 1) {
                    fail("rule " + id + " is armed twice: fault and observation ids share one namespace");
                }
                return path.prepared(id);
            } else if (step instanceof Step.AwaitObservation await) {
                if (!path.observations().contains(await.id().value())) {
                    fail("awaits observation " + await.id() + " but no causal predecessor certainly prepared it");
                }
                return path;
            } else if (step instanceof Step.Inject inject) {
                String id = inject.rule().id().value();
                if (repeat != null) {
                    fail("repetition " + repeat + " arms rule " + id + ": a rule is armed once, so a repetition cannot contain an Inject");
                }
                if (rules.merge(id, 1, Integer::sum) > 1) {
                    fail("rule " + id + " is armed twice: a rule id names one arming");
                }
                boolean hold = inject.rule().action() instanceof RuleAction.HoldRequest
                        || inject.rule().action() instanceof RuleAction.WithholdResponse;
                var armed = path.armed(id);
                return hold ? armed.with(Set.of(), Set.of(id)) : armed;
            } else if (step instanceof Step.AwaitFaultMatched await) {
                if (!path.faults().contains(await.rule().value()) || disarmed.contains(await.rule().value())) fail("awaits match without a definitely armed fault: " + await.rule());return path;
            } else if (step instanceof Step.AwaitFaultApplied await) {
                if (!path.faults().contains(await.rule().value())) fail("awaits fault " + await.rule() + " but no causal predecessor armed it");
                return path;
            } else if (step instanceof Step.AwaitHold await) {
                if (!path.holds().contains(await.rule().value())) fail("awaits hold " + await.rule() + " but no causal predecessor armed it");
                if(await.responseWithheldTimeout().isPresent() && !responseHoldIds.contains(await.rule().value()))fail("response-withheld wait requires a response hold");
                return path;
            } else if (step instanceof Step.DisarmFault disarm) {
                String id=disarm.rule().value();
                if (depth!=0 || repeat!=null || !path.faults().contains(id) || holdIds.contains(id) || !disarmed.add(id))
                    fail("disarm requires a definitely armed ordinary fault, once on the top-level path: " + id);
                return path;
            } else if (step instanceof Step.ReleaseHold release) {
                if(release.peerCloseTimeout().isPresent() && !retainedResponseHolds.contains(release.rule().value()))fail("peer-close release requires one signal-held response with peer-close retention");
                if (release.severCoordinatorWitness().isPresent() && !discardableResponseHolds.contains(release.rule().value())) fail("broker severance requires one signal-held response without retention or replacement");
                if (release.severCoordinatorWitness().isPresent() && !path.witnesses().contains(release.severCoordinatorWitness().get()))
                    fail("broker severance requires a causally preceding coordinator witness");
                if (repeat != null) {
                    fail("repetition " + repeat + " releases rule " + release.rule() + ": a hold is released once, so a repetition cannot contain a ReleaseHold");
                }
                if (!holdIds.contains(release.rule().value())) {
                    fail("step releases rule " + release.rule() + ", which no earlier step armed as a hold "
                            + "(HoldRequest or WithholdResponse), so there is nothing for it to release");
                } else if (!path.holds().contains(release.rule().value())) {
                    fail("a step releases rule " + release.rule() + " but is not certainly after the step that arms it as a hold: "
                            + "it is armed in an unordered sibling branch or on a path that may not run, so there may be nothing to release");
                }
                return path;
            } else if (step instanceof Step.AwaitIncrementalFetch fetch && fetch.afterWitness().isPresent()) {
                if(!path.witnesses().contains(fetch.afterWitness().orElseThrow()))fail("Fetch wait must follow its anchor witness");
                return path;
            } else if (step instanceof Step.AwaitPartitionProgress e) {
                if(!path.witnesses().contains(e.priorWitness()))fail("partition progress wait must follow its anchor");
                if(!witnessNames.add(e.name()))fail("duplicate partition progress witness "+e.name());
                if(repeat!=null)fail("partition progress wait cannot be repeated");
                return path.with(Set.of(e.name()),Set.of());
            } else if (step instanceof Step.AwaitConnectionRejection e) {
                if(!path.witnesses().contains(e.priorWitness()))fail("connection rejection wait must follow prior accounting");
                if(!witnessNames.add(e.name()))fail("duplicate connection rejection witness "+e.name());
                if(repeat!=null)fail("connection rejection wait cannot be repeated");
                return path.with(Set.of(e.name()),Set.of());
            } else if (step instanceof Step.AwaitGroupEmpty empty) {
                if(!path.witnesses().contains(empty.priorWitness()))fail("empty group wait must follow its prior witness");
                if(!witnessNames.add(empty.name()))fail("duplicate group expiry witness "+empty.name());
                if(repeat!=null)fail("empty group wait cannot be repeated");
                return path.with(Set.of(empty.name()),Set.of());
            } else if (step instanceof Step.AwaitTransactionExpiry expiry) {
                if (!path.witnesses().contains(expiry.priorWitness())) fail("transaction expiry must follow its initial witness");
                if (!witnessNames.add(expiry.name())) fail("duplicate transaction expiry witness " + expiry.name());
                if (repeat != null) fail("transaction expiry cannot be repeated");
                return path.with(Set.of(expiry.name()), Set.of());
            } else if (step instanceof Step.Witness witness) {
                if (witness.name().contains("#")) {
                    fail("witness " + witness.name() + " uses the reserved '#' iteration separator");
                }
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
                Set<String> observations = new HashSet<>(then.observations());
                observations.retainAll(otherwise.observations());
                Set<String> faults = new HashSet<>(then.faults()); faults.retainAll(otherwise.faults());
                return new Path(witnesses, holds, observations, faults);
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
                    fail(who + " reads witness " + witness + " and no earlier step of its causal path certainly took it (a witness taken "
                            + "in an unordered sibling branch, on a path that may not run, or deferred until the workload has finished is not one)");
                }
            }
        }

        Path parallel(Step.Parallel parallel, Path path, int depth, String repeat) {
            if (depth + 1 > MAX_DEPTH) {
                fail("parallel " + parallel.name() + " is nested deeper than " + MAX_DEPTH);
                return path;
            }
            ParallelPlan plan;
            try {
                plan = ParallelPlan.compile(parallel);
            } catch (IllegalArgumentException invalid) {
                fail(invalid.getMessage());
                return path;
            }
            Map<ParallelPlan.Node, Path> after = new HashMap<>();
            for (ParallelPlan.Node node : plan.ordered) {
                // Each predecessor is mandatory at a join. Facts certain at any of them are certain here.
                Path incoming = merge(path, node.predecessors.stream().map(after::get).toList());
                after.put(node, node.barrier() ? incoming : one(node.step, incoming, depth + 1, repeat));
                if (problem != null) return path;
            }
            return merge(path, plan.ends.stream().map(after::get).toList());
        }
    }

    private static Path merge(Path base, List<Path> predecessors) {
        Set<String> witnesses = new HashSet<>(base.witnesses());
        Set<String> holds = new HashSet<>(base.holds());
        Set<String> observations = new HashSet<>(base.observations());
        Set<String> faults = new HashSet<>(base.faults());
        for (Path predecessor : predecessors) {
            witnesses.addAll(predecessor.witnesses());
            holds.addAll(predecessor.holds());
            observations.addAll(predecessor.observations());
            faults.addAll(predecessor.faults());
        }
        return new Path(witnesses, holds, observations, faults);
    }

    // ---- fragment expansion -------------------------------------------------------------------------------------------

    /** The step with every name, rule id, topic and group passed through {@code text}; nothing else is touched. */
    public static Step map(Step step, UnaryOperator<String> text) {
        if (step instanceof Step.PrepareObservation prepare) {
            return new Step.PrepareObservation(new RuleId(text.apply(prepare.id().value())), selector(prepare.selector(), text));
        } else if (step instanceof Step.AwaitObservation await) {
            return new Step.AwaitObservation(new RuleId(text.apply(await.id().value())),await.timeout());
        } else if (step instanceof Step.Inject inject) {
            FaultRule rule = inject.rule();
            return new Step.Inject(new FaultRule(new RuleId(text.apply(rule.id().value())), selector(rule.selector(), text), rule.phase(), rule.action()));
        } else if (step instanceof Step.AwaitFaultMatched await) {
            return new Step.AwaitFaultMatched(new RuleId(text.apply(await.rule().value())),await.timeout());
        } else if (step instanceof Step.AwaitFaultApplied await) {
            return new Step.AwaitFaultApplied(new RuleId(text.apply(await.rule().value())), await.timeout());
        } else if (step instanceof Step.AwaitHold await) {
            return new Step.AwaitHold(new RuleId(text.apply(await.rule().value())),await.responseWithheldTimeout());
        } else if (step instanceof Step.ReleaseHold release) {
            return new Step.ReleaseHold(new RuleId(text.apply(release.rule().value())),release.severCoordinatorWitness().map(text),release.peerCloseTimeout());
        } else if (step instanceof Step.Mutate mutate) {
            return new Step.Mutate(mutation(mutate.mutation(), text), mutate.timing());
        } else if(step instanceof Step.PlaceGroupAwayFromShare place){
            var key=place.key();return new Step.PlaceGroupAwayFromShare(new studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey(text.apply(key.group()),text.apply(key.topic()),key.partition()));
        } else if (step instanceof Step.PlaceTransactionCoordinator place) {
            return new Step.PlaceTransactionCoordinator(text.apply(place.transactionalId()),place.broker());
        } else if (step instanceof Step.PlaceGroupCoordinator place) {
            return new Step.PlaceGroupCoordinator(text.apply(place.group()),place.broker());
        } else if(step instanceof Step.AwaitIncrementalFetch f) {
            return new Step.AwaitIncrementalFetch(f.broker(),f.timeout(),f.minimumConnections(),f.minimumForgotten(),f.afterWitness().map(text));
        } else if(step instanceof Step.AwaitPartitionProgress e) {
            return new Step.AwaitPartitionProgress(text.apply(e.name()),text.apply(e.priorWitness()),new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(text.apply(e.partition().topic()),e.partition().partition()),e.expectedEnd(),e.api(),e.broker(),e.timeout());
        } else if(step instanceof Step.AwaitConnectionRejection e) {
            return new Step.AwaitConnectionRejection(text.apply(e.name()),text.apply(e.priorWitness()),e.broker(),e.minimum(),e.timeout());
        } else if(step instanceof Step.AwaitGroupEmpty e) {
            return new Step.AwaitGroupEmpty(text.apply(e.name()),text.apply(e.priorWitness()),text.apply(e.group()),e.timeout());
        } else if (step instanceof Step.AwaitTransactionExpiry expiry) {
            return new Step.AwaitTransactionExpiry(text.apply(expiry.name()),text.apply(expiry.priorWitness()),text.apply(expiry.transactionalId()),expiry.expectedTimeoutMillis(),expiry.timeout());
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
        } else if (step instanceof Step.AwaitWorkloadCheckpoint checkpoint) {
            return new Step.AwaitWorkloadCheckpoint(text.apply(checkpoint.name()),checkpoint.mode());
        } else if (step instanceof Step.ResumeWorkload resume) {
            return new Step.ResumeWorkload(text.apply(resume.name()));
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
                selector.group().map(text), selector.occurrence(), selector.broker(), selector.includePending());
    }

    private static StateQuery query(StateQuery query, UnaryOperator<String> text) {
        if (query instanceof StateQuery.CommittedOffsets committed) {
            return new StateQuery.CommittedOffsets(text.apply(committed.group()), partitions(committed.partitions(), text));
        } else if (query instanceof StateQuery.PartitionOffsets offsets) {
            return new StateQuery.PartitionOffsets(partitions(offsets.partitions(), text));
        } else if (query instanceof StateQuery.LogRead read) {
            return new StateQuery.LogRead(new TopicPartition(text.apply(read.partition().topic()), read.partition().partition()),
                    read.maxRecords(), read.isolation());
        } else if (query instanceof StateQuery.TransactionState txn) {
            return new StateQuery.TransactionState(text.apply(txn.transactionalId()));
        } else if(query instanceof StateQuery.Topology t && !t.shareKeys().isEmpty()){
            return new StateQuery.Topology(t.topics().stream().map(text).collect(java.util.stream.Collectors.toSet()),t.groups().stream().map(text).collect(java.util.stream.Collectors.toSet()),t.transactionalIds().stream().map(text).collect(java.util.stream.Collectors.toSet()),t.shareKeys().stream().map(x->new studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey(text.apply(x.group()),text.apply(x.topic()),x.partition())).collect(java.util.stream.Collectors.toSet()));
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
