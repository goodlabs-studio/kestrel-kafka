// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Actor;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Close;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Fixed;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.NoAcks;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.NoCommittedRecords;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Open;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Produce;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.QueueProduce;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ReadValuesWindow;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Record;

/**
 * One authoring entry for an operation and what it must show (#525, S23h): the statement is attached where the operation is added, compiles to the
 * canonical assertion the author would otherwise write by hand, keyed by an identity the author never writes, and an operation that must be judged and is
 * not is refused when the plan is assembled.
 */
class OperationAuthoringTest {
    private static final String TOPIC = "orders";

    private static Record record(String value) { return new Record(new Fixed(0), value); }

    private static ReadValuesWindow window() { return new ReadValuesWindow(0, READ_COMMITTED, 4000); }

    // ---- positive: the compiled statement is the hand-written assertion -----------------------------------------------------------------------------------

    @Test void anOperationWithItsStatementsCompilesToTheAssertionsWrittenByHandWithTheSameIdentities() {
        var plan = new PlanBuilder();
        plan.operation(new Open("w"));
        plan.operation(new QueueProduce("w", List.of(record("a"))));
        plan.operation(new NoAcks("w", 2000)).expecting(Expect.noCompletion());
        plan.operation(window()).expecting(Expect.window(READ_COMMITTED, "", 0, List.of("a")));
        plan.operation(new NoCommittedRecords(1, 4000, TopicRef.primary())).expecting(Expect.nothingCommitted(TopicRef.primary(), 1));

        var compiled = plan.assertions(TOPIC);

        // the canonical data an author would write by hand, keyed by the identities the plan generated
        var byHandAnswers = new ActionAnswerOracle(List.of(new ActionAnswerOracle.NoCompletion(ActionRef.generated(3))));
        var byHandReads = new ActorReadOracle(List.of(
                new ActorReadOracle.Window(ActionRef.generated(4), studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.READ_WINDOW, READ_COMMITTED, TOPIC, 0, List.of("a")),
                new ActorReadOracle.Window(ActionRef.generated(5), studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.NO_COMMITTED_RECORDS, READ_COMMITTED, TOPIC, 1, List.of())));
        assertEquals(java.util.Optional.of(byHandAnswers), compiled.answers());
        assertEquals(java.util.Optional.of(byHandReads), compiled.reads());
        assertTrue(compiled.clientOperations().isEmpty(), "a plan that states no outcome leaves the sends to the definition's derived acknowledgement");
        assertEquals(List.of(compiled.reads().orElseThrow(), compiled.answers().orElseThrow()), compiled.all());
    }

    @Test void theCompiledAssertionsSatisfyTheOneMandatoryJudgmentContract() {
        var plan = new PlanBuilder();
        plan.operation(new Open("w"));
        plan.operation(new QueueProduce("w", List.of(record("a"))));
        plan.operation(new NoAcks("w", 2000)).expecting(Expect.noCompletion());
        plan.operation(new ActorWorkload.AwaitAcks("w", 1000)).expecting(Expect.acknowledged());
        plan.operation(window()).expecting(Expect.window(READ_COMMITTED, "", 0, List.of()));
        plan.operation(new Close("w"));
        var compiled = plan.assertions(TOPIC);
        assertDoesNotThrow(() -> OperationJudgment.require(plan.build(TOPIC, List.of(Actor.producer("w", 1))), compiled.all()));
    }

    @Test void aStatementIsKeyedByTheOperationNotByAPositionSoAnInsertionDoesNotReAimIt() {
        var before = new PlanBuilder();
        before.operation(new Open("w"));
        var readBefore = before.operation(window()).expecting(Expect.window(READ_COMMITTED, "", 0, List.of("a")));
        before.operation(new Close("w"));
        var after = new PlanBuilder();
        after.operation(new Open("w"));
        after.operation(new Open("v"));
        after.operation(new Close("v"));
        var readAfter = after.operation(window()).expecting(Expect.window(READ_COMMITTED, "", 0, List.of("a")));
        after.operation(new Close("w"));

        for (var pair : List.of(List.of(before, readBefore), List.of(after, readAfter))) {
            var plan = (PlanBuilder) pair.get(0);
            var read = (Operation) pair.get(1);
            var stated = plan.assertions(TOPIC).reads().orElseThrow().reads().get(0);
            assertEquals(read.ref(), stated.action(), "the statement names the operation it was attached to");
            assertTrue(plan.build(TOPIC, plan == before ? List.of(Actor.producer("w", 1)) : List.of(Actor.producer("w", 1), Actor.producer("v", 1))).find(stated.action()).orElseThrow() instanceof ReadValuesWindow, "and that operation is the read");
        }
        assertEquals(ActionRef.generated(2), readBefore.ref());
        assertEquals(ActionRef.generated(4), readAfter.ref());
    }

    @Test void aFragmentCarriesItsOwnStatementsUnderItsOwnNames() {
        var plan = new PlanBuilder();
        var scope = plan.scoped("extra");
        scope.operation("read", window()).expecting(Expect.window(READ_COMMITTED, "", 0, List.of("x")));
        var stated = plan.assertions(TOPIC).reads().orElseThrow().reads().get(0);
        assertEquals(ActionRef.of("extra-read"), stated.action());
    }

    @Test void anOperationStatesSeveralStatementsOfDifferentKindsAndAnExplicitOutcomeOptsTheSendsIn() {
        var plan = new PlanBuilder();
        plan.operation(new Open("w"));
        plan.operation(new Produce("w", List.of(record("a")))).expecting(Expect.acknowledged());
        var compiled = plan.assertions(TOPIC);
        assertEquals(new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(ActionRef.generated(2), ClientOperationOracle.Outcome.ACKNOWLEDGED))),
                compiled.clientOperations().orElseThrow());
    }

    @Test void observedOnlyCompilesToTheExplicitObservationOnlyDeclaration() {
        var plan = new PlanBuilder();
        plan.operation(new NoAcks("w", 2000)).observedOnly();
        assertEquals(new ActionAnswerOracle(List.of(new ActionAnswerOracle.Observed(ActionRef.generated(1)))), plan.assertions(TOPIC).answers().orElseThrow());
    }

    // ---- negative controls: omission is never consent, and a statement must fit its operation -----------------------------------------------------------

    @Test void anOperationThatMustBeJudgedAndStatesNothingIsRefusedWhenThePlanIsAssembled() {
        var read = new PlanBuilder();
        read.operation(window());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> read.assertions(TOPIC)).getMessage().contains("'#1'"), "the refusal names the operation");

        var answer = new PlanBuilder();
        answer.operation(new NoAcks("w", 2000));
        assertThrows(IllegalArgumentException.class, () -> answer.assertions(TOPIC));
    }

    @Test void aPlanThatStatesSomeSendOutcomeMustStateThemAll() {
        var plan = new PlanBuilder();
        plan.operation(new Produce("w", List.of(record("a")))).expecting(Expect.acknowledged());
        plan.operation(new Produce("w", List.of(record("b"))));
        assertThrows(IllegalArgumentException.class, () -> plan.assertions(TOPIC));
    }

    @Test void aStatementIsOnlyAcceptedForAnOperationThatCanCarryThatKindOfAnswer() {
        var plan = new PlanBuilder();
        assertThrows(IllegalArgumentException.class, () -> plan.operation(new Open("w")).expecting(Expect.window(READ_COMMITTED, "", 0, List.of())), "a read statement on a non-read");
        assertThrows(IllegalArgumentException.class, () -> plan.operation(new Open("w")).expecting(Expect.acknowledged()), "an outcome on a non-send");
        assertThrows(IllegalArgumentException.class, () -> plan.operation(new Open("w")).expecting(Expect.noCompletion()), "an answer on an operation with none");
        assertThrows(IllegalArgumentException.class, () -> plan.operation(new NoAcks("w", 1)).expecting(Expect.featureLevel(2)), "an answer of another kind");
    }

    @Test void anExplicitObservationStatementIsAcceptedForAnOperationThatNeedsNoJudgmentAndStillCompilesToTheObservedAnswer() {
        var plan = new PlanBuilder();
        var lookup = plan.operation(new ActorWorkload.Open("w"));
        var bind = plan.operation(new ActorWorkload.BindGroupCoordinator("g", "w", lookup.ref(), 20000)).expecting(Expect.observed());
        assertEquals(new ActionAnswerOracle(List.of(new ActionAnswerOracle.Observed(bind.ref()))), plan.assertions(TOPIC).answers().orElseThrow());
        // negative controls: an observation cannot sit beside a judgment of the same operation, nor be added after it was waived
        assertThrows(IllegalArgumentException.class, () -> plan.operation(new ActorWorkload.NoAcks("n", 1)).expecting(Expect.noCompletion(), Expect.observed()), "observed beside a judged answer");
        assertThrows(IllegalArgumentException.class, () -> plan.operation(new ActorWorkload.NoAcks("m", 1)).observedOnly().expecting(Expect.observed()), "observed after observedOnly");
    }

    @Test void anOperationStatesAtMostOneStatementOfEachKindAndIsNeverBothJudgedAndObserved() {
        var plan = new PlanBuilder();
        var read = plan.operation(window()).expecting(Expect.window(READ_COMMITTED, "", 0, List.of()));
        assertThrows(IllegalArgumentException.class, () -> read.expecting(Expect.window(READ_COMMITTED, "", 0, List.of("again"))));
        var answered = plan.operation(new NoAcks("w", 1)).expecting(Expect.noCompletion());
        assertThrows(IllegalArgumentException.class, answered::observedOnly);
        var observed = plan.operation(new NoAcks("w", 1)).observedOnly();
        assertThrows(IllegalArgumentException.class, () -> observed.expecting(Expect.noCompletion()));
    }

    @Test void aDataReadCannotBeObservedOnlyBecauseItMustStateTheRecordsItReturned() {
        var plan = new PlanBuilder();
        assertThrows(IllegalArgumentException.class, () -> plan.operation(window()).observedOnly());
        assertFalse(plan.operation(new Open("w")).action() instanceof ReadValuesWindow);
        assertThrows(IllegalArgumentException.class, () -> plan.operation(new Open("w")).observedOnly(), "an operation with no result has nothing to observe");
    }

    // ---- exact-wire statements, statements about a set of operations, and the remaining answers ------------------------------------------------------

    private static ActorWorkload.WireProduce rawProduce() { return new ActorWorkload.WireProduce("raw", 0, 7, "v", 20000); }

    @Test void aWireStatementCompilesToTheOracleWrittenByHandAndADistinctIdentityIsKeyedByTheHandles() {
        var plan = new PlanBuilder();
        plan.operation(new Open("raw"));
        var first = plan.operation(rawProduce()).expecting(Expect.wireError(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.PRODUCE, 20));
        var second = plan.operation(rawProduce()).expecting(Expect.wireObserved(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.PRODUCE));
        plan.distinctIdentity(second, first);
        var byHand = new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected(ActionRef.generated(2), studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.PRODUCE,
                        studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match.EXACT, List.of(20), java.util.OptionalLong.empty()),
                new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected(ActionRef.generated(3), studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.PRODUCE,
                        studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match.ANY, List.of(), java.util.OptionalLong.empty())),
                List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Distinct(ActionRef.generated(3), ActionRef.generated(2))));
        assertEquals(java.util.Optional.of(byHand), plan.assertions(TOPIC).wire());
    }

    @Test void anExactWireRequestThatStatesNoResponseOrTheWrongKindIsRefusedAndCannotBeObservedOnly() {
        var unstated = new PlanBuilder();
        unstated.operation(rawProduce());
        assertThrows(IllegalArgumentException.class, () -> unstated.assertions(TOPIC));
        var plan = new PlanBuilder();
        assertThrows(IllegalArgumentException.class, () -> plan.operation(rawProduce()).expecting(Expect.wireError(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.GROUP, 0)), "a response of another kind");
        assertThrows(IllegalArgumentException.class, () -> plan.operation(new Open("raw")).expecting(Expect.wireRefused(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.PRODUCE)), "a non-wire action");
        assertThrows(IllegalArgumentException.class, () -> plan.operation(rawProduce()).observedOnly(), "a wire request states Match.ANY instead");
    }

    @Test void anOperationHandleOfAnotherPlanIsRefusedBecauseItsGeneratedIdentityMayNameADifferentActionHere() {
        var local = new PlanBuilder();
        local.operation(new Open("raw"));
        var localInit = local.operation(rawProduce()).expecting(Expect.wireObserved(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.PRODUCE));
        var other = new PlanBuilder();
        other.operation(new Open("raw"));
        var foreignA = other.operation(rawProduce());
        var foreignB = other.operation(rawProduce());
        assertEquals(localInit.ref(), foreignA.ref(), "the identities collide: #2 is a different action in each plan");
        assertThrows(IllegalArgumentException.class, () -> local.distinctIdentity(foreignB, localInit), "a foreign later handle");
        assertThrows(IllegalArgumentException.class, () -> local.distinctIdentity(localInit, foreignA), "a foreign earlier handle");
        assertThrows(IllegalArgumentException.class, () -> local.ref(foreignA), "a foreign handle asked for its identity");
        assertEquals(localInit.ref(), local.ref(localInit));
    }

    @Test void aStatementFactoryCannotStateAnAssertionAboutAnotherActionThanTheOneItIsAttachedTo() {
        var plan = new PlanBuilder();
        plan.operation(new Open("w"));
        var read = plan.operation(window());
        var stray = ActionRef.generated(1);
        assertThrows(IllegalArgumentException.class, () -> plan.operation(new NoAcks("w", 1)).expecting(Expect.answer(a -> new ActionAnswerOracle.NoCompletion(stray))), "an answer about #1");
        assertThrows(IllegalArgumentException.class, () -> read.expecting(new Statement.Read((a, topic) -> new ActorReadOracle.Log(stray, READ_COMMITTED, "t", 0, "log"))), "a read about #1");
        assertThrows(IllegalArgumentException.class, () -> plan.operation(rawProduce()).expecting(new Statement.Wire(a -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected(stray,
                studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.PRODUCE, studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match.ANY, List.of(), java.util.OptionalLong.empty()))), "a wire response about #1");
    }

    @Test void aStatementFactoryThatChangesItsMindAfterAttachmentIsCaughtWhenTheAssertionsAreCompiled() {
        var plan = new PlanBuilder();
        plan.operation(new Open("w"));
        var calls = new int[1];
        plan.operation(new NoAcks("w", 1)).expecting(Expect.answer(a -> new ActionAnswerOracle.NoCompletion(calls[0]++ == 0 ? a : ActionRef.generated(1))));
        assertThrows(IllegalArgumentException.class, () -> plan.assertions(TOPIC));
    }

    @Test void anAnswerFactoryStatesTheCanonicalAnswerWrittenByHand() {
        var plan = new PlanBuilder();
        plan.operation(new ActorWorkload.PollNative("r", ActorWorkload.PollMode.ONE_CALL, "", true, 1000)).expecting(Expect.pollContains("x"));
        var byHand = new ActionAnswerOracle(List.of(new ActionAnswerOracle.Polled(ActionRef.generated(1), new ActionAnswerOracle.Contains("x"), ActionAnswerOracle.PollErrors.ANY)));
        assertEquals(java.util.Optional.of(byHand), plan.assertions(TOPIC).answers());
    }

    @Test void theStatementsAreCanonicalDataSoTwoAuthoringsOfOneIdeaAreEqual() {
        var one = new PlanBuilder();
        one.operation(window()).expecting(Expect.agreesWithLog(READ_COMMITTED, "t", 0, "log"));
        var two = new PlanBuilder();
        two.operation(window()).expecting(Expect.agreesWithLog(READ_COMMITTED, "t", 0, "log"));
        assertEquals(one.assertions(TOPIC), two.assertions(TOPIC));
        assertEquals(new ActorReadOracle.Log(ActionRef.generated(1), READ_COMMITTED, "t", 0, "log"), one.assertions(TOPIC).reads().orElseThrow().reads().get(0));
    }
}
