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
        for (int i = 0; i < ACTIONS.size(); i++) all.put(ActionId.legacy(i + 1), ACTIONS.get(i));
        return all;
    }
    private static ActorWireReport.Response got(int ordinal, Kind kind, long offset, Integer... errors) {
        return new ActorWireReport.Response(ActionId.legacy(ordinal), kind, List.of(errors), offset < 0 ? OptionalLong.empty() : OptionalLong.of(offset));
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

    private static ActionRef ref(int ordinal) { return ActionRef.legacy(ordinal); }
    private static List<PlannedAction> plan() { return plannedLegacy(ACTIONS); }
    private static List<PlannedAction> plannedLegacy(List<Action> actions) {
        var all = new ArrayList<PlannedAction>();
        for (int i = 0; i < actions.size(); i++) all.add(new PlannedAction(ActionId.legacy(i + 1), actions.get(i)));
        return all;
    }
    /** What an author states for every request of {@link #ACTIONS}: the request itself holds none of it (#525, S21). */
    private static WireExpectations authored() {
        return new WireExpectations().produce(ref(2), 10).listOffset(ref(3), 4).routing(ref(4), 0, 0).transactionRefused(ref(5)).groupOffset(ref(6), 3)
                .partitionRead(ref(7), 74).partitionRead(ref(8), 0).transactionObserved(ref(9)).group(ref(10), 0);
    }
    private static void refused(List<ActorWireOracle> oracles, String reason) {
        try { ActorWireAdmission.requireJudged(plan(), oracles); } catch (IllegalArgumentException expected) { return; }
        throw new AssertionError(reason);
    }

    @Test void theDefinitionStatesWhatEachExactWireRequestMustAnswer() {
        ActorWireAdmission.requireJudged(plan(), List.of(authored().oracle().orElseThrow()));
        var stated = authored().oracle().orElseThrow().responses();
        var byOrdinal = new java.util.HashMap<Integer, ActorWireOracle.Expected>();
        stated.forEach(e -> byOrdinal.put(e.action().id().legacyOrdinal(), e));
        if (!byOrdinal.containsKey(8)) throw new AssertionError("a Fetch v16 answers in its own receipt, but its error is stated like any partition read's");
        if (byOrdinal.containsKey(1)) throw new AssertionError("an Open is no exact-wire request");
        if (!byOrdinal.get(6).offset().equals(OptionalLong.of(3))) throw new AssertionError("a fetched committed offset is part of the response");
    }

    @Test void aRequestWithNoStatedExpectationIsRefusedNotJudgedAsSuccess() {
        var all = new java.util.ArrayList<>(authored().oracle().orElseThrow().responses());
        all.removeIf(e -> e.action().id().legacyOrdinal() == 2);
        refused(List.of(new ActorWireOracle(all)), "the Produce at 2 states no expectation, so the plan could pass without its response being judged");
        refused(List.of(), "a plan with exact-wire requests and no assertion was admitted");
    }

    @Test void anExpectationForAnotherKindOrAForeignActionIsRefused() {
        var all = new java.util.ArrayList<>(authored().oracle().orElseThrow().responses());
        var wrongKind = new java.util.ArrayList<>(all);
        wrongKind.set(0, new ActorWireOracle.Expected(ref(2), Kind.GROUP, Match.EXACT, List.of(10), OptionalLong.empty()));
        refused(List.of(new ActorWireOracle(wrongKind)), "a group expectation for a Produce was admitted");
        var foreign = new java.util.ArrayList<>(all);
        foreign.add(new ActorWireOracle.Expected(ref(1), Kind.PRODUCE, Match.EXACT, List.of(0), OptionalLong.empty()));
        refused(List.of(new ActorWireOracle(foreign)), "an expectation for an Open was admitted");
        var unstated = new java.util.ArrayList<>(all);
        unstated.removeIf(e -> e.action().id().legacyOrdinal() == 8);
        refused(List.of(new ActorWireOracle(unstated)), "a Fetch v16 with no stated error was admitted");
    }

    @Test void anOffsetIsStatedExactlyWhereTheResponseAnswersOneSuccessfully() {
        var all = new java.util.ArrayList<>(authored().oracle().orElseThrow().responses());
        var noOffset = new java.util.ArrayList<>(all);
        noOffset.set(1, new ActorWireOracle.Expected(ref(3), Kind.LIST_OFFSET, Match.EXACT, List.of(0), OptionalLong.empty()));
        refused(List.of(new ActorWireOracle(noOffset)), "a successful ListOffsets expectation without the offset was admitted");
        var commitOffset = new java.util.ArrayList<>(all);
        commitOffset.set(8, new ActorWireOracle.Expected(ref(10), Kind.GROUP, Match.EXACT, List.of(0), OptionalLong.of(5)));
        refused(List.of(new ActorWireOracle(commitOffset)), "a commit expectation with an offset, which a commit does not answer, was admitted");
    }

    @Test void aDistinctIdentityNamesTwoInitsOfOneActorInOrder() {
        var plan = plannedLegacy(List.of(
                new Open("a"), new Open("b"),
                new TransactionExchange("a", TransactionOperation.DISCOVER, "", Optional.empty(), 0, 5000),                     // 3
                new TransactionExchange("a", TransactionOperation.INIT, "", Optional.empty(), 0, 5000),                         // 4
                new TransactionExchange("a", TransactionOperation.INIT, "", Optional.empty(), 0, 5000)));                       // 5
        var base = new WireExpectations().transaction(ref(3), 0).transaction(ref(4), 0).transaction(ref(5), 0);
        ActorWireAdmission.requireJudged(plan, List.of(base.distinctIdentity(ref(5), ref(4)).oracle().orElseThrow()));
        var wrongOrder = new WireExpectations().transaction(ref(3), 0).transaction(ref(4), 0).transaction(ref(5), 0).distinctIdentity(ref(4), ref(5));
        try { ActorWireAdmission.requireJudged(plan, List.of(wrongOrder.oracle().orElseThrow())); throw new AssertionError("an earlier init was claimed to differ from a later one"); }
        catch (IllegalArgumentException expected) { /* refused */ }
        var notInit = new WireExpectations().transaction(ref(3), 0).transaction(ref(4), 0).transaction(ref(5), 0).distinctIdentity(ref(5), ref(3));
        try { ActorWireAdmission.requireJudged(plan, List.of(notInit.oracle().orElseThrow())); throw new AssertionError("a discovery was claimed to issue an identity"); }
        catch (IllegalArgumentException expected) { /* refused */ }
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
