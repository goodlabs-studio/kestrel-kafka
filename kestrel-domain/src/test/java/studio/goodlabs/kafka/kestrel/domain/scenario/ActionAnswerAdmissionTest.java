// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** A plan's operations that have an answer are judged by exactly one statement of it, of their own kind (#525, S21). */
class ActionAnswerAdmissionTest {
    private static ActorWorkload plan(Action... actions) {
        var all = new java.util.ArrayList<Action>();
        all.add(new Open("w"));
        all.addAll(List.of(actions));
        all.add(new Close("w"));
        return PlanBuilder.legacy("t", List.of(Actor.wire("w")), all);
    }

    private static List<ActionAnswerOracle> stated(ActionAnswerOracle.Answer... answers) {
        return answers.length == 0 ? List.of() : List.of(new ActionAnswerOracle(List.of(answers)));
    }

    private static final ActionRef OP = ActionRef.legacy(3);

    @Test void anOperationWithNoStatedAnswerIsRefused() {
        var plan = plan(new WireConnect("w", 0, 1000), new WireMetadata("w", "t", 12, 1000));
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.requireJudged(plan, stated()));
        assertDoesNotThrow(() -> ActionAnswerAdmission.requireJudged(plan, stated(new ActionAnswerOracle.Metadata(OP, 0, List.of(), List.of()))));
    }

    @Test void anAnswerOfAnotherKindThanItsOperationIsRefused() {
        var plan = plan(new WireConnect("w", 0, 1000), new WireMetadata("w", "t", 12, 1000));
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.requireJudged(plan, stated(new ActionAnswerOracle.ListOffset(OP, 1))));
    }

    @Test void anAnswerForAnActionThatHasNoneIsRefused() {
        var plan = plan(new WireConnect("w", 0, 1000), new WireMetadata("w", "t", 12, 1000));
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.requireJudged(plan, stated(
                new ActionAnswerOracle.Metadata(OP, 0, List.of(), List.of()), new ActionAnswerOracle.MemberError(ActionRef.legacy(2), 0))));
    }

    @Test void twoStatementsOfOneAnswerAreRefused() {
        var plan = plan(new WireConnect("w", 0, 1000), new WireMetadata("w", "t", 12, 1000));
        var one = new ActionAnswerOracle(List.of(new ActionAnswerOracle.Metadata(OP, 0, List.of(), List.of())));
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.requireJudged(plan, List.of(one, one)));
    }

    @Test void aRetryBoundBelongsToAnAttemptThatMustBeAcknowledged() {
        var profile = Actor.profiledProducer("p", new ProducerProfile(4000, 2000, 2000, 1000));
        var rec = new ActorWorkload.Record(new Fixed(0), "v");
        var plan = PlanBuilder.legacy("t", List.of(profile), List.of(new Open("p"), new ProduceAttempt("p", rec, 10000, 20000), new Close("p")));
        var op = ActionRef.legacy(2);
        assertDoesNotThrow(() -> ActionAnswerAdmission.requireJudged(plan, stated(new ActionAnswerOracle.ProduceAttempt(op, ActionAnswerOracle.AttemptOutcome.SUCCESS, Set.of()))));
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.requireJudged(plan, stated(new ActionAnswerOracle.ProduceAttempt(op, ActionAnswerOracle.AttemptOutcome.EITHER, Set.of()))));
    }

    @Test void aClientFailureNeedsADeliveryProfileAndALongerObservationDeadline() {
        var rec = new ActorWorkload.Record(new Fixed(0), "v");
        var plain = PlanBuilder.legacy("t", List.of(Actor.producer("p", 1)), List.of(new Open("p"), new ProduceAttempt("p", rec, 30000, 0), new Close("p")));
        var op = ActionRef.legacy(2);
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.requireJudged(plain, stated(new ActionAnswerOracle.ProduceAttempt(op, ActionAnswerOracle.AttemptOutcome.CLIENT_FAILURE, Set.of()))));
    }
}
