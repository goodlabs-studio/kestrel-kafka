// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Assembles an {@link ActorWorkload} so that every action has a stable identity (consolidation design 5.2, #525 S5).
 *
 * <p>{@link #add} takes a name the author chooses and returns the {@link ActionRef} that later actions and oracles hold; inserting an
 * action anywhere then never re-points a reference, because a reference never says where the action is. {@link #scoped} gives a
 * reusable sequence its own namespace, so the same sequence can be added twice with different parameters without its ids colliding.
 * {@link #addGenerated} generates the id {@code #<n>} of the current position, for a fixed sequence that nothing edits by position (the
 * catalogue's recipes). Named and generated actions are alternatives of one plan and may be added in any order: a name never spells a
 * generated id, so the two cannot collide.
 */
public final class PlanBuilder {
    private final List<PlannedAction> planned = new ArrayList<>();
    private final Set<String> names = new HashSet<>();

    /** Adds a named action; the returned reference is what a later action or oracle holds. */
    public ActionRef add(String id, ActorWorkload.Action action) {
        var actionId = ActionId.named(id);
        if (!names.add(id)) throw new IllegalArgumentException("duplicate action id '" + id + "'");
        planned.add(new PlannedAction(actionId, Objects.requireNonNull(action, "action")));
        return new ActionRef(actionId);
    }

    /** Adds an action under the id generated for its position, {@code #<n>}; the returned reference is what a later action or oracle holds. */
    public ActionRef addGenerated(ActorWorkload.Action action) {
        var id = ActionId.generated(planned.size() + 1);
        planned.add(new PlannedAction(id, Objects.requireNonNull(action, "action")));
        return new ActionRef(id);
    }

    /** The reference to the action added last. */
    public ActionRef last() {
        if (planned.isEmpty()) throw new IllegalStateException("no action added yet");
        return new ActionRef(planned.get(planned.size() - 1).id());
    }

    public int size() { return planned.size(); }

    /** A namespace for a reusable sequence: its ids are {@code <prefix>-<local>}, so two uses with different parameters never collide. */
    public Scope scoped(String prefix) { return new Scope(prefix); }

    public ActorWorkload build(String topic, List<ActorWorkload.Actor> actors) { return build(topic, actors, List.of(), 0); }

    public ActorWorkload build(String topic, List<ActorWorkload.Actor> actors, List<String> interventionCheckpoints) { return build(topic, actors, interventionCheckpoints, 0); }

    public ActorWorkload build(String topic, List<ActorWorkload.Actor> actors, List<String> interventionCheckpoints, int initiallyAbsentPartitions) {
        return new ActorWorkload(topic, actors, List.copyOf(planned), interventionCheckpoints, initiallyAbsentPartitions);
    }

    /** A fixed sequence's plan: every action under the id generated for its position, {@code #<n>}, in order. */
    public static ActorWorkload generated(String topic, List<ActorWorkload.Actor> actors, List<ActorWorkload.Action> actions) { return generated(topic, actors, actions, List.of(), 0); }

    public static ActorWorkload generated(String topic, List<ActorWorkload.Actor> actors, List<ActorWorkload.Action> actions, List<String> interventionCheckpoints) { return generated(topic, actors, actions, interventionCheckpoints, 0); }

    public static ActorWorkload generated(String topic, List<ActorWorkload.Actor> actors, List<ActorWorkload.Action> actions, List<String> interventionCheckpoints, int initiallyAbsentPartitions) {
        var plan = new PlanBuilder();
        actions.forEach(plan::addGenerated);
        return plan.build(topic, actors, interventionCheckpoints, initiallyAbsentPartitions);
    }

    /** One use of a reusable sequence: ids it adds are prefixed, and it hands back the references it created. */
    public final class Scope {
        private final String prefix;

        private Scope(String prefix) {
            this.prefix = Objects.requireNonNull(prefix, "prefix");
            ActionId.named(prefix);
        }

        public ActionRef add(String local, ActorWorkload.Action action) { return PlanBuilder.this.add(prefix + "-" + local, action); }

        /** The reference of an action this scope added earlier. */
        public ActionRef ref(String local) {
            var ref = ActionRef.of(prefix + "-" + local);
            if (!names.contains(prefix + "-" + local)) throw new IllegalArgumentException("unknown action '" + ref + "'");
            return ref;
        }
    }
}
