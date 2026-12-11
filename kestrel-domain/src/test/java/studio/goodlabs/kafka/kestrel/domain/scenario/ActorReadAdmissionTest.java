// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** #455: the reads a typed plan declares are derived from the plan itself, and a receipt is admitted only for exactly its action. */
class ActorReadAdmissionTest {
    private static final ReadIsolation U = ReadIsolation.READ_UNCOMMITTED;
    private static final ReadIsolation C = ReadIsolation.READ_COMMITTED;
    private static final List<Action> ACTIONS = List.of(
            new Open("w"),                                                                                  // 1
            new Readback(C, List.of(new Catalogue.ExpectedRecord(0, 0, null, "a"))),                         // 2
            new ReadTopics(U, List.of(new TopicRead("x", List.of(new Catalogue.ExpectedRecord(0, 0, "k", "x0"))),
                    new TopicRead("y", List.of(new Catalogue.ExpectedRecord(1, 0, null, "y0")))), 5000),     // 3
            new ReadValuesWindow(1, C, List.of("p"), 2000),                                                  // 4
            new NoCommittedRecords(0, 3000),                                                                 // 5
            new ReadValuesWindow(0, U, List.of("v"), 1000, Set.of(), "named"),                               // 6
            new Close("w"));

    private static Map<ActionId, Action> indexed() {
        var all = new java.util.LinkedHashMap<ActionId, Action>();
        for (int i = 0; i < ACTIONS.size(); i++) all.put(ActionId.legacy(i + 1), ACTIONS.get(i));
        return all;
    }
    private static ActorReadReport.ObservedRecord seen(String topic, int partition, long offset, String key, String value) {
        return new ActorReadReport.ObservedRecord(topic, partition, offset, key, value);
    }
    private static List<ActorReadReport.Read> valid() {
        return List.of(
                new ActorReadReport.Read(ActionId.legacy(2), Kind.READBACK, C, 0, List.of(seen("t", 0, 0, null, "a"))),
                new ActorReadReport.Read(ActionId.legacy(3), Kind.READ_TOPICS, U, 0, List.of(seen("x", 0, 0, "k", "x0"), seen("y", 1, 0, null, "y0"))),
                new ActorReadReport.Read(ActionId.legacy(4), Kind.READ_WINDOW, C, 2000, List.of(seen("t", 1, 0, null, "p"))),
                new ActorReadReport.Read(ActionId.legacy(5), Kind.NO_COMMITTED_RECORDS, C, 3000, List.of()));
    }
    private static List<ActorReadReport.Read> replacing(int ordinal, ActorReadReport.Read read) {
        var all = new ArrayList<ActorReadReport.Read>();
        for (var r : valid()) all.add(r.action().equals(ActionId.legacy(ordinal)) ? read : r);
        return all;
    }
    private static void rejected(List<ActorReadReport.Read> reads) {
        try { ActorReadAdmission.validate("t", indexed(), reads); } catch (IllegalArgumentException expected) { return; }
        throw new AssertionError("a misattributed or malformed read receipt was admitted");
    }

    @Test void theDeclaredReadsAreDerivedFromThePlanItself() {
        var oracle = ActorReadAdmission.oracle("t", indexed()).orElseThrow();
        var expected = oracle.reads();
        if (expected.size() != 4) throw new AssertionError(expected.toString());
        var readback = (ActorReadOracle.Prefix) expected.get(0);
        if (!readback.action().equals(ActionRef.legacy(2)) || readback.kind() != Kind.READBACK || readback.isolation() != C
                || !readback.topics().get(0).topic().equals("t")) throw new AssertionError(readback.toString());
        var topics = (ActorReadOracle.Prefix) expected.get(1);
        if (!topics.action().equals(ActionRef.legacy(3)) || topics.topics().size() != 2 || topics.kind() != Kind.READ_TOPICS) throw new AssertionError(topics.toString());
        var window = (ActorReadOracle.Window) expected.get(2);
        if (!window.action().equals(ActionRef.legacy(4)) || window.partition() != 1 || !window.values().equals(List.of("p"))) throw new AssertionError(window.toString());
        var none = (ActorReadOracle.Window) expected.get(3);
        if (!none.action().equals(ActionRef.legacy(5)) || none.isolation() != C || !none.values().isEmpty()) throw new AssertionError(none.toString());
        // the named window is judged through its log witness, not here
        if (expected.stream().anyMatch(e -> e.action().equals(ActionRef.legacy(6)))) throw new AssertionError("the named read witness is not an actor read");
    }

    @Test void aPlanWithoutReadsDeclaresNoObligation() {
        if (ActorReadAdmission.oracle("t", Map.of(ActionId.legacy(1), new Open("w"), ActionId.legacy(2), new Close("w"))).isPresent()) throw new AssertionError();
    }

    @Test void exactlyTheDeclaredReceiptsAreAdmitted() {
        ActorReadAdmission.validate("t", indexed(), valid());
        // an omitted receipt is not an admission failure: the oracle judges the run invalid
        ActorReadAdmission.validate("t", indexed(), valid().subList(0, 2));
        ActorReadAdmission.validate("t", indexed(), List.of());
    }

    @Test void aReceiptForAnotherActionOrKindIsRejected() {
        rejected(replacing(2, new ActorReadReport.Read(ActionId.legacy(1), Kind.READBACK, C, 0, List.of())));       // not a read action
        rejected(replacing(2, new ActorReadReport.Read(ActionId.legacy(9), Kind.READBACK, C, 0, List.of())));       // no such action
        rejected(replacing(2, new ActorReadReport.Read(ActionId.legacy(2), Kind.READ_TOPICS, C, 0, List.of())));    // another kind
        rejected(replacing(5, new ActorReadReport.Read(ActionId.legacy(5), Kind.READ_WINDOW, C, 3000, List.of()))); // another kind
        rejected(replacing(4, new ActorReadReport.Read(ActionId.legacy(6), Kind.READ_WINDOW, U, 1000, List.of()))); // a named witness read
    }

    @Test void aRecordOfAnUndeclaredTopicOrPartitionIsRejected() {
        rejected(replacing(2, new ActorReadReport.Read(ActionId.legacy(2), Kind.READBACK, C, 0, List.of(seen("other", 0, 0, null, "a")))));
        rejected(replacing(3, new ActorReadReport.Read(ActionId.legacy(3), Kind.READ_TOPICS, U, 0, List.of(seen("z", 0, 0, null, "a")))));
        rejected(replacing(4, new ActorReadReport.Read(ActionId.legacy(4), Kind.READ_WINDOW, C, 2000, List.of(seen("t", 0, 0, null, "p")))));
        rejected(replacing(5, new ActorReadReport.Read(ActionId.legacy(5), Kind.NO_COMMITTED_RECORDS, C, 3000, List.of(seen("u", 0, 0, null, "p")))));
    }

    @Test void aWindowReadForLessThanItsDeclaredDurationIsRejected() {
        rejected(replacing(4, new ActorReadReport.Read(ActionId.legacy(4), Kind.READ_WINDOW, C, 1999, List.of(seen("t", 1, 0, null, "p")))));
        rejected(replacing(5, new ActorReadReport.Read(ActionId.legacy(5), Kind.NO_COMMITTED_RECORDS, C, 0, List.of())));
        rejected(replacing(2, new ActorReadReport.Read(ActionId.legacy(2), Kind.READBACK, C, 5, List.of(seen("t", 0, 0, null, "a")))));
    }
}
