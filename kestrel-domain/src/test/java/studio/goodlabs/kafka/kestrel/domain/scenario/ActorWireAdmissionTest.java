// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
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
            new WireProduce("w", 0, 7, "v", 10, 5000),                                                              // 2
            new WireListOffset("w", 0, 7, -1, 4, 5000),                                                             // 3
            new EstablishRouting("w", "g", "tx", 5000),                                                             // 4
            new TransactionExchange("w", TransactionOperation.END, WireOutcome.NONZERO, 0, "", Optional.of(true), 0, false, 5000), // 5
            new GroupExchange("w", GroupOperation.FETCH, 0, OptionalLong.of(3), false, 5000, ""),                   // 6
            new WirePartitionRead("w", 0, PartitionReadOperation.FETCH, 12, 0, 74, 5000),                           // 7
            new WirePartitionRead("w", 0, PartitionReadOperation.FETCH, 16, -1, 0, 5000),                           // 8 typed by the Fetch receipts
            new TransactionExchange("w", TransactionOperation.PRODUCE, WireOutcome.ANY, 0, "p", Optional.empty(), 0, false, 5000),  // 9
            new GroupExchange("w", GroupOperation.COMMIT, 0, OptionalLong.of(5), false, 5000, ""),                  // 10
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

    @Test void theDeclaredResponsesAreDerivedFromThePlanItself() {
        var expected = ActorWireAdmission.oracle(indexed()).orElseThrow().responses();
        var ordinals = expected.stream().map(e -> e.action().id().legacyOrdinal()).toList();
        if (!ordinals.equals(List.of(2, 3, 4, 5, 6, 7, 9, 10))) throw new AssertionError(ordinals.toString());
        var byOrdinal = new java.util.HashMap<Integer, ActorWireOracle.Expected>();
        expected.forEach(e -> byOrdinal.put(e.action().id().legacyOrdinal(), e));
        if (!byOrdinal.get(2).errors().equals(List.of(10)) || byOrdinal.get(2).kind() != Kind.PRODUCE) throw new AssertionError();
        if (!byOrdinal.get(3).errors().equals(List.of(0)) || !byOrdinal.get(3).offset().equals(OptionalLong.of(4))) throw new AssertionError();
        if (!byOrdinal.get(4).errors().equals(List.of(0, 0))) throw new AssertionError();
        if (byOrdinal.get(5).match() != Match.NONZERO || byOrdinal.get(9).match() != Match.ANY) throw new AssertionError();
        if (!byOrdinal.get(6).offset().equals(OptionalLong.of(3))) throw new AssertionError("a fetched committed offset is part of the response");
        if (byOrdinal.get(10).offset().isPresent()) throw new AssertionError("a commit request's offset is not a response");
        if (!byOrdinal.get(7).errors().equals(List.of(74)) || byOrdinal.get(7).kind() != Kind.PARTITION_READ) throw new AssertionError();
        if (byOrdinal.containsKey(8)) throw new AssertionError("Fetch v16 is judged by its own receipt");
    }

    @Test void aPlanWithoutExactWireResponsesDeclaresNoObligation() {
        if (ActorWireAdmission.oracle(Map.of(ActionId.legacy(1), new Open("w"), ActionId.legacy(2), new Close("w"))).isPresent()) throw new AssertionError();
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
