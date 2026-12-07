// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Causal validation shared by Java and remote definitions. Workload lifecycle is explicit. */
final class ScenarioCausality {
    private enum Effect { ARM, MUTATE, RELEASE, READ, START, FINISH, SIGNAL }
    private enum Phase { PREPARING, RUNNING, PAUSED, LIVE_PAUSED, COMPLETED }

    private ScenarioCausality() {}

    static Optional<String> problem(List<Step> steps) {
        try {
            var all = Steps.flatten(steps);
            long starts = all.stream().filter(Step.StartWorkload.class::isInstance).count();
            long finishes = all.stream().filter(Step.AwaitWorkload.class::isInstance).count();
            if (starts > 1 || finishes > 1 || starts != finishes) {
                throw new Invalid("workload lifecycle requires exactly one StartWorkload and one AwaitWorkload, or neither");
            }
            validateCheckpoints(steps);
            Phase end = sequence(steps, Phase.PREPARING, false);
            if (starts == 1 && end != Phase.COMPLETED) throw new Invalid("workload does not certainly complete");
            return Optional.empty();
        } catch (Invalid invalid) {
            return Optional.of(invalid.getMessage());
        }
    }

    /** Checkpoints are mandatory top-level pairs; nested interventions cannot change their ownership. */
    private static void validateCheckpoints(List<Step> steps) {
        Set<String> names = new java.util.HashSet<>();
        String paused = null;
        for (Step step : steps) {
            for (Step child : Steps.flatten(Steps.children(step))) {
                if (child instanceof Step.AwaitWorkloadCheckpoint || child instanceof Step.ResumeWorkload) {
                    throw new Invalid("workload checkpoints must be top-level mandatory steps");
                }
            }
            if (step instanceof Step.AwaitWorkloadCheckpoint checkpoint) {
                if (paused != null || !names.add(checkpoint.name())) {
                    throw new Invalid("overlapping or duplicate workload checkpoint " + checkpoint.name());
                }
                paused = checkpoint.name();
            } else if (step instanceof Step.ResumeWorkload resume) {
                if (!resume.name().equals(paused)) throw new Invalid("resume does not match an open workload checkpoint " + resume.name());
                paused = null;
            }
        }
        if (paused != null) throw new Invalid("workload checkpoint " + paused + " has no resume");
    }

    private static Phase sequence(List<Step> steps, Phase phase, boolean optional) {
        for (Step step : steps) {
            if (step instanceof Step.StartWorkload) {
                if (optional || phase != Phase.PREPARING) throw new Invalid("StartWorkload must execute once on a mandatory causal path");
                phase = Phase.RUNNING;
            } else if (step instanceof Step.AwaitWorkload) {
                if (optional || phase != Phase.RUNNING) throw new Invalid("AwaitWorkload must be certainly after StartWorkload on a mandatory causal path");
                phase = Phase.COMPLETED;
            } else if (step instanceof Step.AwaitWorkloadCheckpoint checkpoint) {
                if (phase != Phase.RUNNING) throw new Invalid("checkpoint " + checkpoint.name() + " requires an active workload");
                phase = checkpoint.mode() == Step.CheckpointMode.LIVE_CONTROL_LANE ? Phase.LIVE_PAUSED : Phase.PAUSED;
            } else if (step instanceof Step.ResumeWorkload resume) {
                if (phase != Phase.PAUSED && phase != Phase.LIVE_PAUSED) throw new Invalid("resume " + resume.name() + " requires a paused workload");
                phase = Phase.RUNNING;
            } else if (step instanceof Step.Inject inject && phase == Phase.LIVE_PAUSED) {
                if (!inject.liveScoped())
                    throw new Invalid("live arming requires a scoped future request or an explicitly permitted one-shot broker-scoped Fetch rule");
            } else if (step instanceof Step.PrepareObservation prepare && phase == Phase.LIVE_PAUSED) {
                var selector = prepare.selector();
                if (selector.includePending() || selector.group().isEmpty() && selector.topic().isEmpty())
                    throw new Invalid("live observation requires a scoped future-request selector");
            } else if (step instanceof Step.Inject inject && phase != Phase.PREPARING && phase != Phase.PAUSED && phase != Phase.LIVE_PAUSED) {
                throw new Invalid("rule " + inject.rule().id() + " may be armed after workload start: a race even for different selectors");
            } else if (step instanceof Step.PrepareObservation prepare && phase != Phase.PREPARING && phase != Phase.PAUSED && phase != Phase.LIVE_PAUSED) {
                throw new Invalid("observation " + prepare.id() + " may be armed after workload start: a race");
            } else if (step instanceof Step.DisarmFault && (optional || (phase != Phase.PAUSED && phase != Phase.LIVE_PAUSED))) {
                throw new Invalid("disarm requires a mandatory cooperative workload checkpoint");
            } else if (step instanceof Step.ReleaseHold release && release.severCoordinatorWitness().isPresent() && phase != Phase.RUNNING && phase != Phase.LIVE_PAUSED) {
                throw new Invalid("broker severance requires an active workload");
            } else if (step instanceof Step.PlaceGroupAwayFromShare || step instanceof Step.PlaceGroupCoordinator || step instanceof Step.PlaceTransactionCoordinator) {
                if(phase!=Phase.PREPARING || optional)throw new Invalid("coordinator placement requires mandatory pre-workload setup");
            } else if (step instanceof Step.Mutate mutate) {
                if ((phase == Phase.RUNNING || phase == Phase.LIVE_PAUSED) && mutate.timing() == Step.MutationTiming.QUIESCENT) {
                    throw new Invalid("mutation during active workload has no quiescent boundary: use a cooperative checkpoint, AwaitWorkload or explicit DURING_WORKLOAD timing");
                }
                if (phase != Phase.RUNNING && phase != Phase.LIVE_PAUSED && mutate.timing() == Step.MutationTiming.DURING_WORKLOAD) {
                    throw new Invalid("DURING_WORKLOAD mutation requires the active workload lifecycle outside a checkpoint");
                }
            } else if (step instanceof Step.AwaitPartitionProgress && (phase != Phase.LIVE_PAUSED || optional)) {
                throw new Invalid("partition progress requires a mandatory live checkpoint");
            } else if (step instanceof Step.AwaitConnectionRejection && (phase != Phase.LIVE_PAUSED || optional)) {
                throw new Invalid("connection rejection wait requires a mandatory live workload checkpoint");
            } else if (step instanceof Step.AwaitGroupEmpty && (phase != Phase.LIVE_PAUSED || optional)) {
                throw new Invalid("group expiry requires a mandatory live workload checkpoint");
            } else if (step instanceof Step.AwaitTransactionExpiry && (phase != Phase.PAUSED || optional)) {
                throw new Invalid("transaction expiry requires a mandatory quiescent workload checkpoint");
            } else if (step instanceof Step.AwaitIncrementalFetch && phase == Phase.COMPLETED) {
                throw new Invalid("incremental Fetch wait requires an active workload");
            } else if ((step instanceof Step.AwaitObservation || step instanceof Step.AwaitHold || step instanceof Step.AwaitFaultApplied || step instanceof Step.AwaitFaultMatched || step instanceof Step.AwaitIncrementalFetch || step instanceof Step.ReleaseHold r && r.peerCloseTimeout().isEmpty()) && phase == Phase.PAUSED) {
                throw new Invalid(Steps.kind(step) + " cannot wait for traffic inside a quiescent workload checkpoint");
            } else if ((step instanceof Step.AwaitObservation || step instanceof Step.AwaitHold || step instanceof Step.AwaitFaultApplied || step instanceof Step.AwaitFaultMatched || step instanceof Step.AwaitIncrementalFetch || step instanceof Step.ReleaseHold) && phase == Phase.PREPARING) {
                throw new Invalid(Steps.kind(step) + " requires a causal predecessor StartWorkload; awaiting traffic never starts a workload");
            } else if (step instanceof Step.Conditional c) {
                sequence(c.then(), phase, true);
                sequence(c.otherwise(), phase, true);
            } else if (step instanceof Step.Repeat r) {
                sequence(r.body(), phase, true);
            } else if (step instanceof Step.Parallel parallel) {
                phase = parallel(parallel, phase, optional);
            }
        }
        return phase;
    }

    private static Set<Effect> effects(Step step) {
        Set<Effect> effects = EnumSet.noneOf(Effect.class);
        for (Step leaf : Steps.flatten(List.of(step))) {
            if (leaf instanceof Step.Inject || leaf instanceof Step.PrepareObservation) effects.add(Effect.ARM);
            if (leaf instanceof Step.Mutate || leaf instanceof Step.PlaceGroupAwayFromShare || leaf instanceof Step.PlaceGroupCoordinator || leaf instanceof Step.PlaceTransactionCoordinator || leaf instanceof Step.DisarmFault) effects.add(Effect.MUTATE);
            if (leaf instanceof Step.ReleaseHold release) {
                effects.add(Effect.RELEASE);
                if (release.severCoordinatorWitness().isPresent()) { effects.add(Effect.MUTATE); effects.add(Effect.READ); }
            }
            if (leaf instanceof Step.Witness w && w.timing() == Step.WitnessTiming.WHEN_REACHED || leaf instanceof Step.AwaitTransactionExpiry || leaf instanceof Step.AwaitGroupEmpty || leaf instanceof Step.AwaitConnectionRejection || leaf instanceof Step.AwaitPartitionProgress || leaf instanceof Step.PlaceGroupAwayFromShare || leaf instanceof Step.PlaceGroupCoordinator || leaf instanceof Step.PlaceTransactionCoordinator) effects.add(Effect.READ);
            if (leaf instanceof Step.AwaitObservation || leaf instanceof Step.AwaitHold || leaf instanceof Step.AwaitFaultApplied || leaf instanceof Step.AwaitFaultMatched || leaf instanceof Step.AwaitIncrementalFetch) effects.add(Effect.READ);
            if (leaf instanceof Step.AwaitSignal) effects.add(Effect.SIGNAL);
            if (leaf instanceof Step.StartWorkload) effects.add(Effect.START);
            if (leaf instanceof Step.AwaitWorkload) effects.add(Effect.FINISH);
        }
        return effects;
    }

    /** A barrier or parallel join establishes all mandatory predecessor effects, not a choice between them. */
    private static Phase parallel(Step.Parallel parallel, Phase initial, boolean optional) {
        ParallelPlan plan = ParallelPlan.compile(parallel);
        Map<ParallelPlan.Node, Phase> after = new HashMap<>();
        Map<ParallelPlan.Node, Set<Effect>> effects = new java.util.LinkedHashMap<>();
        for (ParallelPlan.Node node : plan.ordered) {
            if (!node.barrier()) effects.put(node, effects(node.step));
        }
        for (var a : effects.entrySet()) {
            for (var b : effects.entrySet()) {
                if (a.getKey().branch == b.getKey().branch || a.getValue().isEmpty() || b.getValue().isEmpty()) continue;
                if (!plan.before(a.getKey(), b.getKey()) && !plan.before(b.getKey(), a.getKey())
                        && conflict(a.getValue(), b.getValue())) {
                    throw new Invalid("parallel " + parallel.name() + ": unordered " + Steps.kind(a.getKey().step)
                            + " and " + Steps.kind(b.getKey().step) + " have conflicting effects (a race); order them with a barrier");
                }
            }
        }
        for (ParallelPlan.Node node : plan.ordered) {
            Phase incoming = node.predecessors.stream().map(after::get).reduce(initial, ScenarioCausality::later);
            after.put(node, node.barrier() ? incoming : sequence(List.of(node.step), incoming, optional));
        }
        return plan.ends.stream().map(after::get).reduce(initial, ScenarioCausality::later);
    }

    private static Phase later(Phase a, Phase b) { return a.ordinal() >= b.ordinal() ? a : b; }

    private static boolean conflict(Set<Effect> a, Set<Effect> b) {
        return a.stream().anyMatch(ScenarioCausality::exclusive) || b.stream().anyMatch(ScenarioCausality::exclusive);
    }

    private static boolean exclusive(Effect effect) { return effect != Effect.READ && effect != Effect.SIGNAL; }

    private static final class Invalid extends RuntimeException {
        private static final long serialVersionUID = 1L;
        Invalid(String message) { super(message); }
    }
}
