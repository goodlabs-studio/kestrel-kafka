// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Conservative causal validation shared by Java and remote definitions. No inferred workload schedule. */
final class ScenarioCausality {
    private enum Effect { ARM, MUTATE, RELEASE, READ, START, WAIT, SIGNAL }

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
            if (step instanceof Step.WaitFor && started) {
                throw new Invalid("WaitFor may arm after workload start: use an external signal for an explicitly ordered later transition");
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
        return step instanceof Step.WaitFor || step instanceof Step.AwaitSignal || step instanceof Step.ReleaseHold;
    }

    private static Set<Effect> effects(Step step, boolean started) {
        Set<Effect> effects = EnumSet.noneOf(Effect.class);
        for (Step leaf : Steps.flatten(List.of(step))) {
            if (leaf instanceof Step.Inject) effects.add(Effect.ARM);
            if (leaf instanceof Step.Mutate) effects.add(Effect.MUTATE);
            if (leaf instanceof Step.ReleaseHold) effects.add(Effect.RELEASE);
            if (leaf instanceof Step.Witness w && w.timing() == Step.WitnessTiming.WHEN_REACHED) effects.add(Effect.READ);
            if (leaf instanceof Step.WaitFor) effects.add(Effect.WAIT);
            if (leaf instanceof Step.AwaitSignal) effects.add(Effect.SIGNAL);
            if (!started && starts(leaf)) effects.add(Effect.START);
        }
        return effects;
    }

    private record Node(int branch, Step step, int before, int after, Set<Effect> effects) {}

    /** A barrier is one shared vertex; normal steps are edges between branch-local frontiers. */
    private static boolean parallel(Step.Parallel parallel, boolean started) {
        if (parallel.policy() == Step.JoinPolicy.FAIL_FAST) {
            throw new Invalid("parallel " + parallel.name() + ": FAIL_FAST is not deterministic; use WAIT_ALL");
        }
        Map<String, Integer> barriers = new HashMap<>();
        List<Set<Integer>> edges = new ArrayList<>();
        List<Node> nodes = new ArrayList<>();
        for (int b = 0; b < parallel.branches().size(); b++) {
            int frontier = vertex(edges);
            for (Step step : parallel.branches().get(b).steps()) {
                int end;
                if (step instanceof Step.Barrier barrier) {
                    end = barriers.computeIfAbsent(barrier.name(), ignored -> vertex(edges));
                } else {
                    end = vertex(edges);
                    nodes.add(new Node(b, step, frontier, end, effects(step, started)));
                }
                edges.get(frontier).add(end);
                frontier = end;
            }
        }
        // At most MAX_STEPS + branch count vertices. Reachability, not thread scheduling, orders effects.
        boolean[][] reaches = new boolean[edges.size()][edges.size()];
        for (int i = 0; i < edges.size(); i++) {
            java.util.ArrayDeque<Integer> todo = new java.util.ArrayDeque<>();
            todo.add(i);
            while (!todo.isEmpty()) {
                int v = todo.removeFirst();
                if (!reaches[i][v]) {
                    reaches[i][v] = true;
                    todo.addAll(edges.get(v));
                }
            }
        }
        for (Node a : nodes) {
            for (Node b : nodes) {
                if (a.branch == b.branch || a.effects.isEmpty() || b.effects.isEmpty()) continue;
                boolean before = reaches[a.after][b.before];
                boolean after = reaches[b.after][a.before];
                if (before && a.effects.contains(Effect.START)
                        && (b.effects.contains(Effect.ARM) || b.effects.contains(Effect.WAIT))) {
                    throw new Invalid("parallel " + parallel.name() + ": arming after workload start is a race");
                }
                if (!before && !after && conflict(a.effects, b.effects)) {
                    throw new Invalid("parallel " + parallel.name() + ": unordered " + Steps.kind(a.step)
                            + " and " + Steps.kind(b.step) + " have conflicting effects (a race); order them with a barrier");
                }
            }
        }
        boolean anyStarted = started;
        for (Step.Branch branch : parallel.branches()) {
            anyStarted |= sequence(branch.steps(), started);
        }
        return anyStarted;
    }

    private static int vertex(List<Set<Integer>> edges) {
        edges.add(new java.util.HashSet<>());
        return edges.size() - 1;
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
