// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * One action of an authored plan together with what the experiment requires of its receipt (#525, S23h; design record
 * {@code unified-operation-statement-authoring}). {@link PlanBuilder#operation} appends the action and hands this back: the identity is the plan's, the
 * author never writes it, and the statements attached with {@link #expecting} are keyed by it, so an insertion between two operations cannot re-aim a
 * statement. The request stays input-only and the statements stay canonical assertion data; {@link PlanBuilder#assertions} compiles them beside the plan.
 *
 * <p>A statement is accepted only for an action that can carry that kind of answer, and an operation is either judged or explicitly
 * {@link #observedOnly observed only}; omission is never read as consent ({@link PlanBuilder#assertions} refuses an operation that is neither).
 */
public final class Operation {
    private final PlanBuilder owner;
    private final PlannedAction planned;
    private final List<Statement> statements = new ArrayList<>();
    private boolean observedOnly;

    Operation(PlanBuilder owner, PlannedAction planned) { this.owner = owner; this.planned = planned; }

    /** Whether the plan {@code plan} added this operation: a handle is an identity of one plan and means nothing, or something else, in another. */
    boolean ownedBy(PlanBuilder plan) { return owner == plan; }

    /**
     * Requires that what a statement built names the action it is attached to. A statement factory receives the operation's identity and must state its
     * assertion about exactly that action; one that returns an assertion about another action would judge something the author never attached it to, and
     * once it is canonical data nothing could tell.
     */
    void bound(ActionRef stated) {
        require(ref().equals(stated), "a statement attached to the " + describe() + " states an assertion about action '" + stated + "', not about the operation it is attached to");
    }

    /** The identity of the action in the plan. */
    public ActionRef ref() { return new ActionRef(planned.id()); }

    public ActorWorkload.Action action() { return planned.action(); }

    ActionId id() { return planned.id(); }

    List<Statement> statements() { return List.copyOf(statements); }

    boolean isObservedOnly() { return observedOnly; }

    /** Attaches what the operation's receipt, answer or read must show; any number of statements, of at most one per kind. */
    public Operation expecting(Statement... stated) {
        for (var statement : stated) {
            require(!observedOnly, "the " + describe() + " is stated as observed only, so it can state no judgment");
            if (statement instanceof Statement.Answer a) {
                var admitted = ActionAnswerAdmission.kind(planned.action());
                var answer = a.of().apply(ref());
                bound(answer.action());
                // An explicit observation is the author's own waiver and fits any operation, including setup that needs no judgment.
                require(answer instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.Observed || admitted != null && admitted.isInstance(answer), "the " + describe() + " cannot carry that answer: " + kindOf(admitted));
            } else if (statement instanceof Statement.Wire w) {
                var kind = ActorWireAdmission.judgedKind(planned.action());
                var response = w.of().apply(ref());
                bound(response.action());
                require(kind != null && kind == response.kind(), "the " + describe() + " is not an exact-wire request of the kind that statement states a response for");
            } else if (statement instanceof Statement.Read r) {
                bound(r.of().apply(ref(), "topic").action());
                require(ActorReadAdmission.supports(planned.action()), "the " + describe() + " is not a data read, so it cannot state the records a read returned");
            } else if (statement instanceof Statement.Outcome) {
                require(ClientOperationAdmission.supports(planned.action()), "the " + describe() + " is not a send or a transaction transition, so it cannot state an acknowledgement outcome");
            }
            for (var held : statements) require(held.getClass() != statement.getClass(), "the " + describe() + " already states a " + statement.getClass().getSimpleName().toLowerCase() + " judgment: one statement of each kind");
            statements.add(statement);
        }
        return this;
    }

    /**
     * The author's explicit statement that nothing is required of what this operation answered: it is performed, its receipt is recorded, and no
     * assertion judges it. Compiles to the explicit observation-only declaration of the one mandatory-judgment contract. Refused for an operation whose family
     * has no such form (a data read states the records it returned, and an operation judged by its own independent evidence cannot be waived).
     */
    public Operation observedOnly() {
        require(statements.isEmpty(), "the " + describe() + " already states a judgment, so it cannot also be observed only");
        require(ActionAnswerAdmission.supports(planned.action()) || ClientOperationAdmission.supports(planned.action()),
                "the " + describe() + " has no observed-only form: state what it must show");
        observedOnly = true;
        return this;
    }

    private String describe() { return "operation '" + planned.id() + "' (" + planned.action().getClass().getSimpleName() + ")"; }

    private static String kindOf(Class<?> admitted) { return admitted == null ? "no answer is stated for this kind of action" : "it answers a " + admitted.getSimpleName(); }

    private static void require(boolean ok, String why) { if (!ok) throw new IllegalArgumentException(why); }
}
