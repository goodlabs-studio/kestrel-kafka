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
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;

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
    private final List<Operation> operations = new ArrayList<>();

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

    /**
     * Adds an action under the id generated for its position, {@code #<n>}, and returns the {@link Operation}: the action together with what the experiment
     * requires of its receipt, answer or read ({@link Operation#expecting}). This is the authoring entry (#525, S23h): the author never writes an identity
     * and never pairs a statement with a position.
     */
    public Operation operation(ActorWorkload.Action action) {
        addGenerated(action);
        return track();
    }

    /** As {@link #operation(ActorWorkload.Action)}, under a name the author chooses (a reusable fragment names its actions so no generated identity is needed inside it). */
    public Operation operation(String id, ActorWorkload.Action action) {
        add(id, action);
        return track();
    }

    private Operation track() {
        var operation = new Operation(this, planned.get(planned.size() - 1));
        operations.add(operation);
        return operation;
    }

    /**
     * What the statements attached to the operations state, compiled into the one assertion of each kind the definition holds, each in the order of the
     * operations (and of the statements of one operation), so the result is exactly the assertion an author would write by hand. {@code planTopic} is the plan's
     * topic, which a read that names no other topic addresses.
     *
     * <p>Every operation that has a result an experiment must judge states it, or states that it is {@link Operation#observedOnly observed only}; an operation
     * that does neither is refused here, when the definition is assembled, and never read as consent. A plan that states the outcome of any send or transaction
     * transition states it for all of them; a plan that states none leaves them to the acknowledgement the definition derives as the common case.
     *
     * @throws IllegalArgumentException when an operation that must be judged states nothing
     */
    public Compiled assertions(String planTopic) {
        boolean outcomesStated = operations.stream().anyMatch(o -> o.statements().stream().anyMatch(Statement.Outcome.class::isInstance));
        var answers = new ArrayList<ActionAnswerOracle.Answer>();
        var reads = new ArrayList<ActorReadOracle.Expected>();
        var outcomes = new ArrayList<ClientOperationOracle.Expected>();
        var wire = new ArrayList<ActorWireOracle.Expected>();
        for (var operation : operations) {
            var action = operation.action();
            var statements = operation.statements();
            boolean answered = statements.stream().anyMatch(Statement.Answer.class::isInstance), read = statements.stream().anyMatch(Statement.Read.class::isInstance),
                    outcome = statements.stream().anyMatch(Statement.Outcome.class::isInstance);
            boolean observed = operation.isObservedOnly();
            if (ActorWireAdmission.judgedKind(action) != null && statements.stream().noneMatch(Statement.Wire.class::isInstance)) throw unjudged(operation, "the response it received");
            if (ActionAnswerAdmission.supports(action) && !answered && !observed) throw unjudged(operation, "its answer");
            if (ActorReadAdmission.supports(action) && !read) throw unjudged(operation, "the records it returned");
            if (outcomesStated && ClientOperationAdmission.supports(action) && !outcome && !observed) throw unjudged(operation, "how it ended");
            if (observed) answers.add(new ActionAnswerOracle.Observed(operation.ref()));
            for (var statement : statements) {
                if (statement instanceof Statement.Answer a) { var built = a.of().apply(operation.ref()); operation.bound(built.action()); answers.add(built); }
                else if (statement instanceof Statement.Read r) { var built = r.of().apply(operation.ref(), planTopic); operation.bound(built.action()); reads.add(built); }
                else if (statement instanceof Statement.Outcome o) outcomes.add(new ClientOperationOracle.Expected(operation.ref(), o.outcome()));
                else if (statement instanceof Statement.Wire w) { var built = w.of().apply(operation.ref()); operation.bound(built.action()); wire.add(built); }
            }
        }
        return new Compiled(answers.isEmpty() ? Optional.empty() : Optional.of(new ActionAnswerOracle(answers)),
                reads.isEmpty() ? Optional.empty() : Optional.of(new ActorReadOracle(reads)),
                outcomes.isEmpty() ? Optional.empty() : Optional.of(new ClientOperationOracle(outcomes)),
                wire.isEmpty() ? Optional.empty() : Optional.of(new ActorWireOracle(wire, List.copyOf(distinct))));
    }

    private final List<ActorWireOracle.Distinct> distinct = new ArrayList<>();

    /**
     * A statement about a set of operations: the identity issued to the InitProducerId answered to {@code later} must differ from the one issued to
     * {@code earlier}. It is keyed by the two operations' identities, so an insertion between them cannot re-aim it.
     */
    public PlanBuilder distinctIdentity(Operation later, Operation earlier) {
        distinct.add(new ActorWireOracle.Distinct(ref(later), ref(earlier)));
        return this;
    }

    /**
     * The identity of an operation of this plan, for a bespoke oracle that keys its statement by action. A handle belongs to the plan that added it: the
     * generated identities of two plans collide (both have a {@code #1}), and once an identity is a plain reference nothing can tell which plan it was
     * meant for, so a handle of another plan is refused here.
     */
    public ActionRef ref(Operation operation) {
        Objects.requireNonNull(operation, "operation");
        if (!operation.ownedBy(this)) throw new IllegalArgumentException("operation '" + operation.id() + "' (" + operation.action().getClass().getSimpleName() + ") belongs to another plan, whose identity '" + operation.id() + "' may name a different action here");
        return operation.ref();
    }

    private static IllegalArgumentException unjudged(Operation operation, String what) {
        return new IllegalArgumentException("the plan declares operation '" + operation.id() + "' (" + operation.action().getClass().getSimpleName() + ") but states nothing about "
                + what + ": state it with expecting, or state explicitly that it is observed only");
    }

    /**
     * The assertions the statements of a plan compile to, one of each kind at most. {@link #all} lists them in the order a hand-written definition states them
     * (reads, answers, client operations); a definition that orders them otherwise places the three itself.
     */
    public record Compiled(Optional<ActionAnswerOracle> answers, Optional<ActorReadOracle> reads, Optional<ClientOperationOracle> clientOperations, Optional<ActorWireOracle> wire) {
        public List<Assertion> all() {
            var all = new ArrayList<Assertion>();
            reads.ifPresent(all::add);
            answers.ifPresent(all::add);
            clientOperations.ifPresent(all::add);
            wire.ifPresent(all::add);
            return all;
        }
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

        /** The operation form of {@link #add}: the action under {@code <prefix>-<local>}, with what its receipt must show attached by the fragment itself. */
        public Operation operation(String local, ActorWorkload.Action action) { return PlanBuilder.this.operation(prefix + "-" + local, action); }

        /** The reference of an action this scope added earlier. */
        public ActionRef ref(String local) {
            var ref = ActionRef.of(prefix + "-" + local);
            if (!names.contains(prefix + "-" + local)) throw new IllegalArgumentException("unknown action '" + ref + "'");
            return ref;
        }
    }
}
