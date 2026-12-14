// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Function;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * What an experiment requires of one operation's receipt, answer or read, stated without naming the operation (#525, S23h; design record
 * {@code unified-operation-statement-authoring}). A statement is the canonical assertion data for one kind of receipt with the operation left open: it is
 * bound to the operation it is attached to ({@link Operation#expecting}), and {@link PlanBuilder#assertions} compiles every attached statement into the one
 * assertion of its kind that the definition holds. An author never writes the identity of the operation a statement judges, so inserting or moving an
 * operation cannot re-aim a statement. The statements are built by {@link Expect}.
 */
public sealed interface Statement {
    /** An answer of the operation, as the one {@link ActionAnswerOracle} states it. */
    record Answer(Function<ActionRef, ActionAnswerOracle.Answer> of) implements Statement {
        public Answer { Objects.requireNonNull(of, "answer"); }
    }

    /** What a data read must have returned; the plan topic, which a read that names no other topic addresses, is given when the assertion is compiled. */
    record Read(BiFunction<ActionRef, String, ActorReadOracle.Expected> of) implements Statement {
        public Read { Objects.requireNonNull(of, "read"); }
    }

    /** What the response of an exact-wire request must have been, as the one wire assertion states it. */
    record Wire(Function<ActionRef, studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected> of) implements Statement {
        public Wire { Objects.requireNonNull(of, "wire"); }
    }

    /** How a send or a transaction transition must have ended. */
    record Outcome(ClientOperationOracle.Outcome outcome) implements Statement {
        public Outcome { Objects.requireNonNull(outcome, "outcome"); }
    }
}
