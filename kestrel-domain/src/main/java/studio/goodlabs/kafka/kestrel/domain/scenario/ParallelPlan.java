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
import java.util.PriorityQueue;
import java.util.Set;

/** The causal graph of a parallel scope. A shared barrier is a single join/split vertex, not a branch-local step. */
final class ParallelPlan {
    static final class Node {
        final int index;
        final int branch;
        final Step step;
        final Set<Node> predecessors = new LinkedHashSet<>();
        final Set<Node> successors = new LinkedHashSet<>();

        Node(int index, int branch, Step step) {
            this.index = index;
            this.branch = branch;
            this.step = step;
        }

        boolean barrier() { return step instanceof Step.Barrier; }
    }

    final List<Node> ordered;
    final List<Node> ends;
    private final boolean[][] reaches;

    private ParallelPlan(List<Node> ordered, List<Node> ends, boolean[][] reaches) {
        this.ordered = List.copyOf(ordered);
        this.ends = List.copyOf(ends);
        this.reaches = reaches;
    }

    boolean before(Node a, Node b) { return reaches[a.index][b.index]; }

    static ParallelPlan compile(Step.Parallel parallel) {
        List<Node> nodes = new ArrayList<>();
        List<Node> ends = new ArrayList<>();
        Map<String, Node> barriers = new HashMap<>();
        Map<String, Integer> parties = new java.util.TreeMap<>();
        for (int b = 0; b < parallel.branches().size(); b++) {
            Step.Branch branch = parallel.branches().get(b);
            Set<String> seen = new HashSet<>();
            Node previous = null;
            for (Step step : branch.steps()) {
                Node node;
                if (step instanceof Step.Barrier barrier) {
                    String name = barrier.name();
                    if (!seen.add(name)) {
                        throw new IllegalArgumentException("barrier " + name + " appears in branch " + branch.name()
                                + " of " + parallel.name() + " more than once: a branch reaches a barrier once");
                    }
                    parties.merge(name, 1, Integer::sum);
                    node = barriers.computeIfAbsent(name, ignored -> add(nodes, -1, step));
                } else {
                    // An inner parallel scope owns its own barriers. Conditional/repeat may not hide an outer barrier.
                    checkUnscopedBarriers(step, branch.name(), parallel.name());
                    node = add(nodes, b, step);
                }
                if (previous != null) {
                    previous.successors.add(node);
                    node.predecessors.add(previous);
                }
                previous = node;
            }
            ends.add(previous);
        }
        parties.forEach((name, count) -> {
            if (count < 2) throw new IllegalArgumentException("barrier " + name + " is reached by one branch of "
                    + parallel.name() + ": a barrier needs at least two branches to wait for each other");
        });
        int[] incoming = new int[nodes.size()];
        PriorityQueue<Node> ready = new PriorityQueue<>(java.util.Comparator.comparingInt(n -> n.index));
        for (Node node : nodes) {
            incoming[node.index] = node.predecessors.size();
            if (incoming[node.index] == 0) ready.add(node);
        }
        List<Node> ordered = new ArrayList<>();
        while (!ready.isEmpty()) {
            Node node = ready.remove();
            ordered.add(node);
            for (Node next : node.successors) {
                if (--incoming[next.index] == 0) ready.add(next);
            }
        }
        if (ordered.size() != nodes.size()) {
            throw new IllegalArgumentException("parallel " + parallel.name()
                    + " has a cycle in barrier ordering: its branches cannot all arrive");
        }
        boolean[][] reaches = new boolean[nodes.size()][nodes.size()];
        for (int i = ordered.size() - 1; i >= 0; i--) {
            Node node = ordered.get(i);
            for (Node next : node.successors) {
                reaches[node.index][next.index] = true;
                for (int j = 0; j < nodes.size(); j++) {
                    reaches[node.index][j] |= reaches[next.index][j];
                }
            }
        }
        return new ParallelPlan(ordered, ends, reaches);
    }

    private static Node add(List<Node> nodes, int branch, Step step) {
        Node node = new Node(nodes.size(), branch, step);
        nodes.add(node);
        return node;
    }

    private static void checkUnscopedBarriers(Step step, String branch, String parallel) {
        if (step instanceof Step.Parallel) return;
        if (step instanceof Step.Barrier barrier) {
            throw new IllegalArgumentException("barrier " + barrier.name() + " in branch " + branch + " of " + parallel
                    + " is not at the top level of the branch: a branch that does not reach it would leave the others waiting");
        }
        for (Step child : Steps.children(step)) checkUnscopedBarriers(child, branch, parallel);
    }
}
