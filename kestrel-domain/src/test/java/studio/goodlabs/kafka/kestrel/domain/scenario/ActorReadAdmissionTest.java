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

/** #455, #525 S21: a read is a request and the definition states what it returns; a statement agrees with its request, and a receipt is admitted only for exactly its action. */
class ActorReadAdmissionTest {
    private static final ReadIsolation U = ReadIsolation.READ_UNCOMMITTED;
    private static final ReadIsolation C = ReadIsolation.READ_COMMITTED;
    private static final List<Action> ACTIONS = List.of(
            new Open("w"),                                                                                  // 1
            new Readback(C, List.of(new ReadExtent(0, 1))),                                                 // 2
            new ReadTopics(U, List.of(new TopicRead("x", List.of(new ReadExtent(0, 1))),
                    new TopicRead("y", List.of(new ReadExtent(1, 1)))), 5000),                               // 3
            new ReadValuesWindow(1, C, 2000),                                                              // 4
            new NoCommittedRecords(0, 3000),                                                                 // 5
            new ReadValuesWindow(0, U, 1000, "named"),                                                   // 6
            new Close("w"));

    private static Map<ActionId, Action> indexed() {
        var all = new java.util.LinkedHashMap<ActionId, Action>();
        for (int i = 0; i < ACTIONS.size(); i++) all.put(ActionId.generated(i + 1), ACTIONS.get(i));
        return all;
    }
    private static ActorReadReport.ObservedRecord seen(String topic, int partition, long offset, String key, String value) {
        return new ActorReadReport.ObservedRecord(topic, partition, offset, key, value);
    }
    private static List<ActorReadReport.Read> valid() {
        return List.of(
                new ActorReadReport.Read(ActionId.generated(2), Kind.READBACK, C, 0, List.of(seen("t", 0, 0, null, "a"))),
                new ActorReadReport.Read(ActionId.generated(3), Kind.READ_TOPICS, U, 0, List.of(seen("x", 0, 0, "k", "x0"), seen("y", 1, 0, null, "y0"))),
                new ActorReadReport.Read(ActionId.generated(4), Kind.READ_WINDOW, C, 2000, List.of(seen("t", 1, 0, null, "p"))),
                new ActorReadReport.Read(ActionId.generated(5), Kind.NO_COMMITTED_RECORDS, C, 3000, List.of()));
    }
    private static List<ActorReadReport.Read> replacing(int ordinal, ActorReadReport.Read read) {
        var all = new ArrayList<ActorReadReport.Read>();
        for (var r : valid()) all.add(r.action().equals(ActionId.generated(ordinal)) ? read : r);
        return all;
    }
    private static void rejected(List<ActorReadReport.Read> reads) {
        try { ActorReadAdmission.validate("t", indexed(), reads); } catch (IllegalArgumentException expected) { return; }
        throw new AssertionError("a misattributed or malformed read receipt was admitted");
    }

    /** What an author states for the reads of {@link #ACTIONS} (the named window is judged by its witness, which this test does not use), beside each request. */
    private static ActorReadOracle authored() {
        var plan = new PlanBuilder();
        plan.operation(ACTIONS.get(0));
        plan.operation(ACTIONS.get(1)).expecting(Expect.readback(C, List.of(new Catalogue.ExpectedRecord(0, 0, null, "a"))));
        plan.operation(ACTIONS.get(2)).expecting(Expect.topics(U, List.of(
                new ActorReadOracle.TopicPrefix("x", List.of(new ActorReadOracle.ExpectedRecord(0, 0, "k", "x0"))),
                new ActorReadOracle.TopicPrefix("y", List.of(new ActorReadOracle.ExpectedRecord(1, 0, null, "y0"))))));
        plan.operation(ACTIONS.get(3)).expecting(Expect.window(C, "", 1, List.of("p")));
        plan.operation(ACTIONS.get(4)).expecting(Expect.nothingCommitted(studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.primary(), 0));
        return plan.assertions("t").reads().orElseThrow();
    }

    private static void shapeOf(ActorReadOracle.Expected stated) {
        var id = stated.action().id();
        ActorReadAdmission.shape("t", id, indexed().get(id), stated);
    }

    @Test void theDefinitionStatesWhatEachReadMustReturnAndTheRequestStatesNone() {
        var expected = authored().reads();
        if (expected.size() != 4) throw new AssertionError(expected.toString());
        for (var stated : expected) shapeOf(stated);
        var readback = (ActorReadOracle.Prefix) expected.get(0);
        if (!readback.action().equals(ActionRef.generated(2)) || readback.kind() != Kind.READBACK || readback.isolation() != C
                || !readback.topics().get(0).topic().equals("t")) throw new AssertionError(readback.toString());
        var window = (ActorReadOracle.Window) expected.get(2);
        if (!window.action().equals(ActionRef.generated(4)) || window.partition() != 1 || !window.values().equals(List.of("p"))) throw new AssertionError(window.toString());
        var none = (ActorReadOracle.Window) expected.get(3);
        if (!none.action().equals(ActionRef.generated(5)) || none.isolation() != C || !none.values().isEmpty()) throw new AssertionError(none.toString());
        // a window that names a log witness has the receipt of any window; its agreement with the witness is the definition's statement
        if (ActorReadAdmission.kind(ACTIONS.get(5)) != Kind.READ_WINDOW) throw new AssertionError("a named window has the window receipt");
        // the request asks for a read to be performed, and nothing in it says what it must return
        if (ACTIONS.stream().anyMatch(a -> a instanceof Readback r && r.extent().isEmpty())) throw new AssertionError();
    }

    @Test void aStatementThatDisagreesWithItsRequestIsRefused() {
        var good = authored().reads();
        // another kind, another isolation, another topic, other records per partition, another partition: each is refused before any run
        var asWindow = new ActorReadOracle.Window(ActionRef.generated(2), Kind.READ_WINDOW, C, "t", 0, List.of("a"));
        var otherIsolation = new ActorReadOracle.Prefix(ActionRef.generated(2), Kind.READBACK, U, ((ActorReadOracle.Prefix) good.get(0)).topics());
        var otherTopic = new ActorReadOracle.Prefix(ActionRef.generated(2), Kind.READBACK, C, List.of(new ActorReadOracle.TopicPrefix("other", ((ActorReadOracle.Prefix) good.get(0)).topics().get(0).records())));
        var tooMany = new ActorReadOracle.Prefix(ActionRef.generated(2), Kind.READBACK, C, List.of(new ActorReadOracle.TopicPrefix("t",
                List.of(new ActorReadOracle.ExpectedRecord(0, 0, null, "a"), new ActorReadOracle.ExpectedRecord(0, 1, null, "b")))));
        var otherPartition = new ActorReadOracle.Window(ActionRef.generated(4), Kind.READ_WINDOW, C, "t", 0, List.of("p"));
        for (var wrong : List.<ActorReadOracle.Expected>of(asWindow, otherIsolation, otherTopic, tooMany, otherPartition)) {
            try { shapeOf(wrong); } catch (IllegalArgumentException expected) { continue; }
            throw new AssertionError("a read statement that disagrees with its request was admitted: " + wrong);
        }
    }

    @Test void aPrefixReadReportingARecordOfAPartitionItDidNotAddressIsForeign() {
        // the readback asks for partition 0 of "t" and the topics read asks for x-0 and y-1: a record of another partition is not what was asked for
        rejected(replacing(2, new ActorReadReport.Read(ActionId.generated(2), Kind.READBACK, C, 0, List.of(seen("t", 0, 0, null, "a"), seen("t", 1, 0, null, "stray")))));
        rejected(replacing(3, new ActorReadReport.Read(ActionId.generated(3), Kind.READ_TOPICS, U, 0, List.of(seen("x", 0, 0, "k", "x0"), seen("x", 1, 0, null, "stray"), seen("y", 1, 0, null, "y0")))));
        // further records of an addressed partition stay permitted: a prefix says nothing of what follows it
        ActorReadAdmission.validate("t", indexed(), replacing(2, new ActorReadReport.Read(ActionId.generated(2), Kind.READBACK, C, 0,
                List.of(seen("t", 0, 0, null, "a"), seen("t", 0, 1, null, "more")))));
    }

    @Test void aPlanWithoutReadsDeclaresNoObligation() {
        var plan = new PlanBuilder();
        plan.operation(new Open("w"));
        if (plan.assertions("t").reads().isPresent()) throw new AssertionError();
    }

    @Test void exactlyTheDeclaredReceiptsAreAdmitted() {
        ActorReadAdmission.validate("t", indexed(), valid());
        // an omitted receipt is not an admission failure: the oracle judges the run invalid
        ActorReadAdmission.validate("t", indexed(), valid().subList(0, 2));
        ActorReadAdmission.validate("t", indexed(), List.of());
    }

    @Test void aReceiptForAnotherActionOrKindIsRejected() {
        rejected(replacing(2, new ActorReadReport.Read(ActionId.generated(1), Kind.READBACK, C, 0, List.of())));       // not a read action
        rejected(replacing(2, new ActorReadReport.Read(ActionId.generated(9), Kind.READBACK, C, 0, List.of())));       // no such action
        rejected(replacing(2, new ActorReadReport.Read(ActionId.generated(2), Kind.READ_TOPICS, C, 0, List.of())));    // another kind
        rejected(replacing(5, new ActorReadReport.Read(ActionId.generated(5), Kind.READ_WINDOW, C, 3000, List.of()))); // another kind
    }

    @Test void aRecordOfAnUndeclaredTopicOrPartitionIsRejected() {
        rejected(replacing(2, new ActorReadReport.Read(ActionId.generated(2), Kind.READBACK, C, 0, List.of(seen("other", 0, 0, null, "a")))));
        rejected(replacing(3, new ActorReadReport.Read(ActionId.generated(3), Kind.READ_TOPICS, U, 0, List.of(seen("z", 0, 0, null, "a")))));
        rejected(replacing(4, new ActorReadReport.Read(ActionId.generated(4), Kind.READ_WINDOW, C, 2000, List.of(seen("t", 0, 0, null, "p")))));
        rejected(replacing(5, new ActorReadReport.Read(ActionId.generated(5), Kind.NO_COMMITTED_RECORDS, C, 3000, List.of(seen("u", 0, 0, null, "p")))));
    }

    @Test void aWindowReadForLessThanItsDeclaredDurationIsRejected() {
        rejected(replacing(4, new ActorReadReport.Read(ActionId.generated(4), Kind.READ_WINDOW, C, 1999, List.of(seen("t", 1, 0, null, "p")))));
        rejected(replacing(5, new ActorReadReport.Read(ActionId.generated(5), Kind.NO_COMMITTED_RECORDS, C, 0, List.of())));
        rejected(replacing(2, new ActorReadReport.Read(ActionId.generated(2), Kind.READBACK, C, 5, List.of(seen("t", 0, 0, null, "a")))));
    }
}
