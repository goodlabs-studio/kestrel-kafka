// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** #455: the exact-wire responses a typed plan declares are derived from the plan itself, and a receipt is admitted only for exactly its action. */
class ActorWireAdmissionTest {
    private static final List<Action> ACTIONS = List.of(
            new Open("w"),                                                                                          // 1
            new WireProduce("w", 0, 7, "v", 5000),                                                              // 2
            new WireListOffset("w", 0, 7, -1, 5000),                                                             // 3
            new EstablishRouting("w", "g", "tx", 5000),                                                             // 4
            new TransactionExchange("w", TransactionOperation.END, "", Optional.of(true), 0, 5000), // 5
            new GroupExchange("w", GroupOperation.FETCH, OptionalLong.empty(), false, 5000, ""),                   // 6
            new WirePartitionRead("w", 0, PartitionReadOperation.FETCH, 12, 0, 5000),                           // 7
            new WirePartitionRead("w", 0, PartitionReadOperation.FETCH, 16, -1, 5000),                           // 8 typed by the Fetch receipts
            new TransactionExchange("w", TransactionOperation.PRODUCE, "p", Optional.empty(), 0, 5000),  // 9
            new GroupExchange("w", GroupOperation.COMMIT, OptionalLong.of(5), false, 5000, ""),                  // 10
            new Close("w"));

    private static Map<ActionId, Action> indexed() {
        var all = new java.util.LinkedHashMap<ActionId, Action>();
        for (int i = 0; i < ACTIONS.size(); i++) all.put(ActionId.generated(i + 1), ACTIONS.get(i));
        return all;
    }
    private static ActorWireReport.Response got(int ordinal, Kind kind, long offset, Integer... errors) {
        return new ActorWireReport.Response(ActionId.generated(ordinal), kind, List.of(errors), offset < 0 ? OptionalLong.empty() : OptionalLong.of(offset));
    }
    private static List<ActorWireReport.Response> valid() {
        return List.of(got(2, Kind.PRODUCE, -1, 10), got(3, Kind.LIST_OFFSET, 4, 0), got(4, Kind.ROUTING, -1, 0, 0), got(5, Kind.TRANSACTION, -1, 48),
                got(6, Kind.GROUP, 3, 0), got(7, Kind.PARTITION_READ, -1, 74), got(9, Kind.TRANSACTION, -1, 0), got(10, Kind.GROUP, -1, 0));
    }
    private static List<ActorWireReport.Response> replacing(ActorWireReport.Response read) {
        var all = new ArrayList<ActorWireReport.Response>();
        for (var r : valid()) all.add(r.action().equals(read.action()) ? read : r);
        if (valid().stream().noneMatch(r -> r.action().equals(read.action()))) all.add(read);
        return all;
    }
    private static void rejected(List<ActorWireReport.Response> responses) {
        try { ActorWireAdmission.validate(indexed(), responses); } catch (IllegalArgumentException expected) { return; }
        throw new AssertionError("a misattributed or malformed wire receipt was admitted");
    }

    private static ActionRef ref(int ordinal) { return ActionRef.generated(ordinal); }
    /** The actions as the plan identifies them, not validated as a runnable workload: this test is about what is stated for the requests. */
    private static List<PlannedAction> plan() { return planned(new PlanBuilder(), ACTIONS, new ArrayList<>()); }
    private static List<PlannedAction> planned(PlanBuilder plan, List<Action> actions, List<Operation> operations) {
        for (var action : actions) operations.add(plan.operation(action));
        return operations.stream().map(o -> new PlannedAction(o.id(), o.action())).toList();
    }
    /** What an author states for every request of {@link #ACTIONS}, beside the request: the request itself holds none of it (#525, S21, S23h). */
    private static ActorWireOracle authored() {
        var plan = new PlanBuilder();
        var stated = new java.util.HashMap<Integer, Statement>();
        stated.put(2, Expect.wireError(Kind.PRODUCE, 10));
        stated.put(3, Expect.wireAnswers(Kind.LIST_OFFSET, 4));
        stated.put(4, Expect.wireRouting(0, 0));
        stated.put(5, Expect.wireRefused(Kind.TRANSACTION));
        stated.put(6, Expect.wireAnswers(Kind.GROUP, 3));
        stated.put(7, Expect.wireError(Kind.PARTITION_READ, 74));
        stated.put(8, Expect.wireError(Kind.PARTITION_READ, 0));
        stated.put(9, Expect.wireObserved(Kind.TRANSACTION));
        stated.put(10, Expect.wireError(Kind.GROUP, 0));
        for (int i = 0; i < ACTIONS.size(); i++) {
            var operation = plan.operation(ACTIONS.get(i));
            if (stated.containsKey(i + 1)) operation.expecting(stated.get(i + 1));
        }
        return plan.assertions("t").wire().orElseThrow();
    }
    private static void refused(List<ActorWireOracle> oracles, String reason) {
        try { OperationJudgment.require(plan(), oracles); } catch (IllegalArgumentException expected) { return; }
        throw new AssertionError(reason);
    }

    @Test void theDefinitionStatesWhatEachExactWireRequestMustAnswer() {
        OperationJudgment.require(plan(), List.of(authored()));
        var stated = authored().responses();
        var byOrdinal = new java.util.HashMap<Integer, ActorWireOracle.Expected>();
        stated.forEach(e -> byOrdinal.put(e.action().id().generatedOrdinal(), e));
        if (!byOrdinal.containsKey(8)) throw new AssertionError("a Fetch v16 answers in its own receipt, but its error is stated like any partition read's");
        if (byOrdinal.containsKey(1)) throw new AssertionError("an Open is no exact-wire request");
        if (!byOrdinal.get(6).offset().equals(OptionalLong.of(3))) throw new AssertionError("a fetched committed offset is part of the response");
    }

    @Test void aRequestWithNoStatedExpectationIsRefusedNotJudgedAsSuccess() {
        var all = new java.util.ArrayList<>(authored().responses());
        all.removeIf(e -> e.action().id().generatedOrdinal() == 2);
        refused(List.of(new ActorWireOracle(all)), "the Produce at 2 states no expectation, so the plan could pass without its response being judged");
        refused(List.of(), "a plan with exact-wire requests and no assertion was admitted");
    }

    @Test void anExpectationForAnotherKindOrAForeignActionIsRefused() {
        var all = new java.util.ArrayList<>(authored().responses());
        var wrongKind = new java.util.ArrayList<>(all);
        wrongKind.set(0, new ActorWireOracle.Expected(ref(2), Kind.GROUP, Match.EXACT, List.of(10), OptionalLong.empty()));
        refused(List.of(new ActorWireOracle(wrongKind)), "a group expectation for a Produce was admitted");
        var foreign = new java.util.ArrayList<>(all);
        foreign.add(new ActorWireOracle.Expected(ref(1), Kind.PRODUCE, Match.EXACT, List.of(0), OptionalLong.empty()));
        refused(List.of(new ActorWireOracle(foreign)), "an expectation for an Open was admitted");
        var unstated = new java.util.ArrayList<>(all);
        unstated.removeIf(e -> e.action().id().generatedOrdinal() == 8);
        refused(List.of(new ActorWireOracle(unstated)), "a Fetch v16 with no stated error was admitted");
    }

    @Test void anOffsetIsStatedExactlyWhereTheResponseAnswersOneSuccessfully() {
        var all = new java.util.ArrayList<>(authored().responses());
        var noOffset = new java.util.ArrayList<>(all);
        noOffset.set(1, new ActorWireOracle.Expected(ref(3), Kind.LIST_OFFSET, Match.EXACT, List.of(0), OptionalLong.empty()));
        refused(List.of(new ActorWireOracle(noOffset)), "a successful ListOffsets expectation without the offset was admitted");
        var commitOffset = new java.util.ArrayList<>(all);
        commitOffset.set(8, new ActorWireOracle.Expected(ref(10), Kind.GROUP, Match.EXACT, List.of(0), OptionalLong.of(5)));
        refused(List.of(new ActorWireOracle(commitOffset)), "a commit expectation with an offset, which a commit does not answer, was admitted");
    }

    @Test void aDistinctIdentityNamesTwoInitsOfOneActorInOrder() {
        var actions = List.<Action>of(
                new Open("a"), new Open("b"),
                new TransactionExchange("a", TransactionOperation.DISCOVER, "", Optional.empty(), 0, 5000),                     // 3
                new TransactionExchange("a", TransactionOperation.INIT, "", Optional.empty(), 0, 5000),                         // 4
                new TransactionExchange("a", TransactionOperation.INIT, "", Optional.empty(), 0, 5000));                        // 5
        var plan = distinct(actions, 5, 4);
        OperationJudgment.require(plan.built(), List.of(plan.oracle()));
        var wrongOrder = distinct(actions, 4, 5);
        try { OperationJudgment.require(wrongOrder.built(), List.of(wrongOrder.oracle())); throw new AssertionError("an earlier init was claimed to differ from a later one"); }
        catch (IllegalArgumentException expected) { /* refused */ }
        var notInit = distinct(actions, 5, 3);
        try { OperationJudgment.require(notInit.built(), List.of(notInit.oracle())); throw new AssertionError("a discovery was claimed to issue an identity"); }
        catch (IllegalArgumentException expected) { /* refused */ }
    }

    private record Distinct(List<PlannedAction> built, ActorWireOracle oracle) {}

    /** The plan of {@code actions} (every exchange stating success) and the statement that the identity of the {@code later}th differs from the {@code earlier}th (1-based). */
    private static Distinct distinct(List<Action> actions, int later, int earlier) {
        var plan = new PlanBuilder();
        var operations = new ArrayList<Operation>();
        var built = planned(plan, actions, operations);
        for (var operation : operations) if (operation.action() instanceof TransactionExchange) operation.expecting(Expect.wireError(Kind.TRANSACTION, 0));
        plan.distinctIdentity(operations.get(later - 1), operations.get(earlier - 1));
        return new Distinct(built, plan.assertions("t").wire().orElseThrow());
    }

    @Test void exactlyTheDeclaredReceiptsAreAdmitted() {
        ActorWireAdmission.validate(indexed(), valid());
        // an omitted receipt is not an admission failure: the oracle judges the run invalid
        ActorWireAdmission.validate(indexed(), valid().subList(0, 3));
        ActorWireAdmission.validate(indexed(), List.of());
    }

    @Test void aReceiptForAnotherActionOrKindIsRejected() {
        rejected(replacing(got(1, Kind.PRODUCE, -1, 0)));                 // not an exact-wire action
        rejected(replacing(got(8, Kind.PARTITION_READ, -1, 0)));           // Fetch v16 has its own receipt
        rejected(replacing(got(12, Kind.PRODUCE, -1, 0)));                 // no such action
        rejected(replacing(got(2, Kind.GROUP, -1, 10)));                   // another kind
        rejected(replacing(got(5, Kind.PRODUCE, -1, 48)));
    }

    @Test void aDuplicateReceiptIsRejected() {
        var twice = new ArrayList<>(valid());
        twice.add(got(2, Kind.PRODUCE, -1, 10));
        rejected(twice);
    }

    @Test void aReceiptOfTheWrongShapeIsRejected() {
        rejected(replacing(got(4, Kind.ROUTING, -1, 0)));                  // routing is two lookups
        rejected(replacing(got(2, Kind.PRODUCE, -1, 10, 0)));              // one response, one code
        rejected(replacing(got(2, Kind.PRODUCE, 5, 10)));                  // a produce answer here carries no offset
        rejected(replacing(got(10, Kind.GROUP, 5, 0)));                    // the commit offset is the request's
    }

    @Test void aResponseThatLacksTheDeclaredOffsetIsAdmittedAndJudgedByTheOracle() {
        // the client received an error answer with no offset: that is what it observed, and the oracle fails it
        ActorWireAdmission.validate(indexed(), replacing(got(3, Kind.LIST_OFFSET, -1, 1)));
        ActorWireAdmission.validate(indexed(), replacing(got(6, Kind.GROUP, -1, 16)));
    }
}
