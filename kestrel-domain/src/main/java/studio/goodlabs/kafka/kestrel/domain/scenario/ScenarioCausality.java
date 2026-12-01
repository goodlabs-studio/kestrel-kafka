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

/** Conservative causal validation shared by Java and remote definitions. No inferred workload schedule. */
final class ScenarioCausality {
    private enum Effect { ARM, MUTATE, RELEASE, READ, START, SIGNAL }

    private ScenarioCausality() {}

    static Optional<String> problem(List<Step> steps) {
        try {
            sequence(steps, false);
            return Optional.empty();
        } catch (Invalid invalid) {
            return Optional.of(invalid.getMessage());
        }
    }

    /** True if traffic may already be running on an incoming path. */
    private static boolean sequence(List<Step> steps, boolean started) {
        for (Step step : steps) {
            if (step instanceof Step.Inject inject && started) {
                throw new Invalid("rule " + inject.rule().id() + " may be armed after workload start: a race even for different selectors");
            }
            if (step instanceof Step.PrepareObservation prepare && started) {
                throw new Invalid("observation " + prepare.id() + " may be armed after workload start: a race");
            }
            if (step instanceof Step.Conditional c) {
                boolean then = sequence(c.then(), started);
                boolean otherwise = sequence(c.otherwise(), started);
                started = then || otherwise;
            } else if (step instanceof Step.Repeat r) {
                boolean after = sequence(r.body(), started);
                // Check the next iteration's incoming state as well; never expand the potentially huge tree.
                if (r.maxIterations() > 1 && after != started) {
                    sequence(r.body(), after);
                }
                started = after;
            } else if (step instanceof Step.Parallel parallel) {
                started = parallel(parallel, started);
            } else if (starts(step)) {
                started = true;
            }
        }
        return started;
    }

    private static boolean starts(Step step) {
        return step instanceof Step.AwaitObservation || step instanceof Step.AwaitSignal || step instanceof Step.ReleaseHold;
    }

    private static Set<Effect> effects(Step step, boolean started) {
        Set<Effect> effects = EnumSet.noneOf(Effect.class);
        for (Step leaf : Steps.flatten(List.of(step))) {
            if (leaf instanceof Step.Inject || leaf instanceof Step.PrepareObservation) effects.add(Effect.ARM);
            if (leaf instanceof Step.Mutate) effects.add(Effect.MUTATE);
            if (leaf instanceof Step.ReleaseHold) effects.add(Effect.RELEASE);
            if (leaf instanceof Step.Witness w && w.timing() == Step.WitnessTiming.WHEN_REACHED) effects.add(Effect.READ);
            if (leaf instanceof Step.AwaitObservation) effects.add(Effect.READ);
            if (leaf instanceof Step.AwaitSignal) effects.add(Effect.SIGNAL);
            if (!started && starts(leaf)) effects.add(Effect.START);
        }
        return effects;
    }

    /** Use the same graph as the definite-witness/hold analysis. A join propagates possible startup from any predecessor. */
    private static boolean parallel(Step.Parallel parallel, boolean started) {
        if (parallel.policy() == Step.JoinPolicy.FAIL_FAST) {
            throw new Invalid("parallel " + parallel.name() + ": FAIL_FAST is not deterministic; use WAIT_ALL");
        }
        ParallelPlan plan = ParallelPlan.compile(parallel);
        Map<ParallelPlan.Node, Boolean> after = new HashMap<>();
        Map<ParallelPlan.Node, Set<Effect>> effects = new java.util.LinkedHashMap<>();
        for (ParallelPlan.Node node : plan.ordered) {
            boolean incoming = started || node.predecessors.stream().anyMatch(after::get);
            if (!node.barrier()) {
                effects.put(node, effects(node.step, incoming));
                after.put(node, sequence(List.of(node.step), incoming));
            } else {
                after.put(node, incoming);
            }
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
        return started || plan.ends.stream().anyMatch(after::get);
    }

    private static boolean conflict(Set<Effect> a, Set<Effect> b) {
        // Read-only operations commute in the absence of other writes. Signals only claim caller-owned state.
        // Everything else needs a causal edge; the generic backend contract cannot prove resource independence.
        return a.stream().anyMatch(ScenarioCausality::exclusive) || b.stream().anyMatch(ScenarioCausality::exclusive);
    }

    private static boolean exclusive(Effect effect) {
        return effect != Effect.READ && effect != Effect.SIGNAL;
    }

    private static final class Invalid extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Invalid(String message) { super(message); }
    }
}
