// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * The one mandatory-judgment contract of the typed actor plan (#455, #525 S21; algebra rule R2). An operation that has a result is a request, and what the
 * experiment requires of the result is stated by the definition, never by the request and never by an executor. A plan that declares such an operation
 * without a statement of what its observation must show would let the run pass without the observation, so it is refused here, for every family of
 * operation alike, and not in a separate check per family that a new family can forget (#455).
 *
 * <p>Each {@link Family} names the operations it declares as verdict-bearing and the assertions that judge them; this class applies the same rules to
 * every family:
 * <ul>
 * <li><b>Exactly one judgment.</b> Every verdict-bearing operation is judged by exactly one statement. A missing statement is refused (omission can never
 * replace an intended expectation), and so are two statements for one operation.</li>
 * <li><b>Observation only is explicit.</b> An author who intends no restriction on what the operation answers states it with
 * {@link ActionAnswerOracle.Observed}, which the family must admit; it is never what an omission means.</li>
 * <li><b>The statement is of the operation's own kind and shape</b> ({@link Family#shape}): it names the request it judges (the keys of a lookup, the
 * partitions of an offset request) and states only what the operation can come to.</li>
 * <li><b>No foreign statement.</b> A statement that names an action that is not an operation of its family judges nothing and is refused.</li>
 * </ul>
 * Whether the observed answer is the stated one is the assertion's verdict, never an admission failure: an absent receipt is missing evidence, and a
 * wrong answer is {@code Failed}.
 */
public final class OperationJudgment {
    private OperationJudgment() {}

    /** What the contract needs of a plan: its operations, the actors they belong to and the plan topic. */
    public record Context(List<PlannedAction> actions, List<ActorWorkload.Actor> actors, String topic) {
        public Context { actions = List.copyOf(actions); actors = List.copyOf(actors); }
    }

    /** One statement of what the observation of one operation must show; {@code body} is the family's own statement (an answer, an expectation, an oracle). */
    public record Statement(ActionRef action, Assertion source, Object body) {}

    /** A family of operations that state their required observation in one kind of assertion. */
    public interface Family {
        /** What a message calls an operation of this family. */
        String label();

        /** Whether the operation is a verdict-bearing operation of this family. */
        boolean declares(ActorWorkload.Action action);

        /** Whether a statement of this family may also judge the operation, which another family requires the judgment of: the statement is checked like any, and none is required. */
        default boolean mayJudge(ActorWorkload.Action action) { return false; }

        /** The statements the definition makes in this family's own vocabulary, one per judged operation. */
        List<Statement> statements(List<? extends Assertion> assertions);

        /**
         * Whether an operation of this family may be stated as observed only. There is no default: a family says yes only when the completion's admission refuses a
         * missing receipt for every operation of it (so that nothing but the receipt's existence is waived), and no when it has its own unrestricted form or an
         * independent-evidence requirement that is intrinsic to the operation's contract.
         */
        boolean observedAllowed();

        /** The checks beyond presence and uniqueness: the kind of the statement and its agreement with the request it judges. */
        default void shape(Context plan, PlannedAction operation, Statement statement, List<? extends Assertion> assertions) {}

        /** Checks that concern the assertions as a whole and not one operation (for instance, how two statements relate). */
        default void whole(Context plan, List<? extends Assertion> assertions) {}
    }

    /** The operations of the families below are the verdict-bearing operations of the plan vocabulary; a family is added here, and nowhere else. */
    static List<Family> families() { return JudgmentFamilies.ALL; }

    /** Whether the operation is verdict-bearing in some family, so that it must be judged or explicitly observed. */
    public static boolean verdictBearing(ActorWorkload.Action action) {
        for (var family : families()) if (family.declares(action)) return true;
        return false;
    }

    private static void require(boolean ok, String why) { if (!ok) throw new IllegalArgumentException(why); }

    /** The operations the definition states as observed only, by action. */
    private static Map<ActionId, ActionAnswerOracle.Observed> observed(List<? extends Assertion> assertions) {
        var result = new LinkedHashMap<ActionId, ActionAnswerOracle.Observed>();
        for (var assertion : assertions) {
            if (!(assertion instanceof ActionAnswerOracle oracle)) continue;
            for (var answer : oracle.answers()) if (answer instanceof ActionAnswerOracle.Observed o) {
                require(result.put(o.action().id(), o) == null, "two assertions state that action " + o.action() + " is observed only");
            }
        }
        return result;
    }

    /**
     * Requires, for every verdict-bearing operation of {@code plan}, exactly one statement of what its observation must show (or the explicit statement that
     * it is observed only), of the kind and shape of the operation, and for nothing else.
     *
     * @throws IllegalArgumentException when an operation is unjudged, judged twice, judged in another kind or shape, or an assertion judges what is no operation of its family
     */
    public static void require(ActorWorkload plan, List<? extends Assertion> assertions) { require(new Context(plan.actions(), plan.actors(), plan.topic()), assertions); }

    /** The same contract over the operations of a plan that is not (yet) a whole workload: the shape rules that read an actor or the topic are not applied. */
    public static void require(List<PlannedAction> actions, List<? extends Assertion> assertions) { require(new Context(actions, List.of(), ""), assertions); }

    private static void require(Context plan, List<? extends Assertion> assertions) {
        var observed = observed(assertions);
        var consumedObserved = new java.util.HashSet<ActionId>();
        for (var family : families()) {
            var stated = new LinkedHashMap<ActionId, List<Statement>>();
            for (var statement : family.statements(assertions)) stated.computeIfAbsent(statement.action().id(), k -> new ArrayList<>()).add(statement);
            for (var planned : plan.actions()) {
                var action = planned.action();
                if (!family.declares(action)) {
                    var also = family.mayJudge(action) ? stated.remove(planned.id()) : null;
                    if (also != null) {
                        require(also.size() == 1, "two assertions state what the " + family.label() + " '" + planned.id() + "' must show");
                        family.shape(plan, planned, also.get(0), assertions);
                    }
                    continue;
                }
                var statements = stated.remove(planned.id());
                var viaObserved = observed.get(planned.id());
                int count = (statements == null ? 0 : statements.size()) + (viaObserved == null ? 0 : 1);
                require(count != 0, "the plan declares the " + family.label() + " '" + planned.id() + "' (" + action.getClass().getSimpleName()
                        + ") but the definition states no judgment of what it must show: state it, or state explicitly that it is observed only");
                require(count == 1, "two assertions state what the " + family.label() + " '" + planned.id() + "' must show");
                if (viaObserved != null) {
                    require(family.observedAllowed(), "the " + family.label() + " '" + planned.id() + "' has its own explicit unrestricted form: state the response it may have, not that it is observed only");
                    consumedObserved.add(planned.id());
                } else family.shape(plan, planned, statements.get(0), assertions);
            }
            require(stated.isEmpty(), "an assertion of the " + family.label() + " family names action(s) " + stated.keySet() + ", which are no " + family.label() + " of the plan");
            family.whole(plan, assertions);
        }
        var foreign = new ArrayList<>(observed.keySet());
        foreign.removeAll(consumedObserved);
        require(foreign.isEmpty(), "an observed-only statement names action(s) " + foreign + ", which are no operation that has a result to judge");
    }
}
