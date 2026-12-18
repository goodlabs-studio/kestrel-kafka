// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

/**
 * The effect and the interference footprint of every step (consolidation design 5.5, constraint C5, #525 S6).
 *
 * <p>A step is an effect on the experiment exactly as an action is: a witness query or a wait can change request counts, timing and a
 * fault window. So an inserted step is held to the rule an inserted action is: only {@link Effect#NONE} and {@link Effect#READ_ONLY}
 * steps may be inserted, and only with an empty footprint or one covered by an {@link InsertionSlot} of the base at that checkpoint. A
 * fault, a mutation, a coordinator placement, an observation rule and every synchronization step are {@link Effect#OTHER}, and a step
 * this class does not know is too, so a change that adds one is a derived definition. A composite step is as effectful as its parts.
 */
public final class StepEffects {
    private StepEffects() {}

    public record Classification(Effect effect, Footprint footprint) {
        static final Classification NEUTRAL = new Classification(Effect.NONE, Footprint.EMPTY);

        Classification and(Classification other) { return new Classification(effect.and(other.effect), footprint.union(other.footprint)); }
    }

    /** The classification of a step, nested steps included. */
    public static Classification classify(Step step) {
        if (step instanceof Step.Witness witness) {
            return new Classification(Effect.READ_ONLY, Footprint.requests(1, 2, 3).onTopics(topics(witness.request().query())).openingConnection());
        }
        if (step instanceof Step.AwaitObservation || step instanceof Step.AwaitIncrementalFetch || step instanceof Step.AwaitHold
                || step instanceof Step.AwaitFaultMatched || step instanceof Step.AwaitFaultApplied || step instanceof Step.AwaitPartitionProgress
                || step instanceof Step.AwaitConnectionRejection || step instanceof Step.AwaitGroupEmpty
                || step instanceof Step.AwaitTransactionExpiry) {
            return new Classification(Effect.NONE, Footprint.EMPTY.consumingTime());
        }
        if (step instanceof Step.Parallel parallel) {
            var all = new Classification(Effect.NONE, Footprint.EMPTY.consumingTime());
            for (var branch : parallel.branches()) all = all.and(classify(branch.steps()));
            return all;
        }
        if (step instanceof Step.Conditional conditional) {
            return classify(conditional.then()).and(classify(conditional.otherwise()));
        }
        if (step instanceof Step.Repeat repeat) {
            return new Classification(Effect.NONE, Footprint.EMPTY.consumingTime()).and(classify(repeat.body()));
        }
        // Faults, mutations, placements, observation rules, releases, barriers, signals and the workload's own lifecycle, and anything
        // this class does not know: effectful.
        return new Classification(Effect.OTHER, Footprint.EMPTY);
    }

    public static Classification classify(List<Step> steps) {
        var all = Classification.NEUTRAL;
        for (var step : steps) all = all.and(classify(step));
        return all;
    }

    private static Set<String> topics(StateQuery query) {
        var topics = new HashSet<String>();
        if (query instanceof StateQuery.LogRead read) topics.add(read.partition().topic());
        else if (query instanceof StateQuery.PartitionOffsets offsets) offsets.partitions().forEach(p -> topics.add(p.topic()));
        else if (query instanceof StateQuery.CommittedOffsets committed) committed.partitions().forEach(p -> topics.add(p.topic()));
        else if (query instanceof StateQuery.Topology topology && !topology.topics().isEmpty()) topics.addAll(topology.topics());
        else topics.add(Footprint.ANY_TOPIC);
        return topics;
    }
}
