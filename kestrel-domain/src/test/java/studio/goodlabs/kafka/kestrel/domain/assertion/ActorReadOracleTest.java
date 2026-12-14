// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * #455: a read a typed actor plan declares is judged from what the client reports it read. A read that is not reported
 * is never judged as read (the evidence is missing, so the run is invalid), a differing one fails, a matching one passes.
 */
class ActorReadOracleTest {
    private static final ReadIsolation U = ReadIsolation.READ_UNCOMMITTED;
    private static final ReadIsolation C = ReadIsolation.READ_COMMITTED;
    private static final ActorReadOracle ORACLE = new ActorReadOracle(List.of(
            new ActorReadOracle.Prefix(ActionRef.generated(4), Kind.READBACK, U, List.of(new ActorReadOracle.TopicPrefix("t", List.of(
                    new ActorReadOracle.ExpectedRecord(0, 0, null, "a"), new ActorReadOracle.ExpectedRecord(0, 2, "", "b"),
                    new ActorReadOracle.ExpectedRecord(1, 0, "k", "c"))))),
            new ActorReadOracle.Prefix(ActionRef.generated(6), Kind.READ_TOPICS, C, List.of(
                    new ActorReadOracle.TopicPrefix("x", List.of(new ActorReadOracle.ExpectedRecord(0, 0, null, "x0"))),
                    new ActorReadOracle.TopicPrefix("y", List.of(new ActorReadOracle.ExpectedRecord(0, 0, null, "y0"))))),
            new ActorReadOracle.Window(ActionRef.generated(8), Kind.READ_WINDOW, C, "t", 0, List.of("p", "q")),
            new ActorReadOracle.Window(ActionRef.generated(9), Kind.NO_COMMITTED_RECORDS, C, "t", 1, List.of())));

    private static ActorReadReport.ObservedRecord seen(String t, int p, long o, String k, String v) {
        return new ActorReadReport.ObservedRecord(t, p, o, k, v);
    }
    private static ActorReadReport.Read read(int ordinal, Kind kind, ReadIsolation iso, long elapsed, ActorReadReport.ObservedRecord... records) {
        return new ActorReadReport.Read(ActionId.generated(ordinal), kind, iso, elapsed, List.of(records));
    }
    private static ActorReadReport.Read readback(ReadIsolation iso, ActorReadReport.ObservedRecord... records) { return read(4, Kind.READBACK, iso, 0, records); }
    private static ActorReadReport.Read topics(ActorReadReport.ObservedRecord... records) { return read(6, Kind.READ_TOPICS, C, 0, records); }
    private static ActorReadReport.Read window(ActorReadReport.ObservedRecord... records) { return read(8, Kind.READ_WINDOW, C, 1000, records); }
    private static ActorReadReport.Read none() { return read(9, Kind.NO_COMMITTED_RECORDS, C, 1000); }
    private static ActorReadReport.ObservedRecord[] matching() {
        return new ActorReadReport.ObservedRecord[] {seen("t", 0, 0, null, "a"), seen("t", 1, 0, "k", "c"), seen("t", 0, 2, "", "b")};
    }
    private static List<ActorReadReport.Read> complete() {
        return List.of(readback(U, matching()), topics(seen("x", 0, 0, null, "x0"), seen("y", 0, 0, null, "y0")),
                window(seen("t", 0, 0, null, "p"), seen("t", 0, 1, null, "q")), none());
    }
    private static Evidence evidence(List<ActorReadReport.Read> reads) {
        return new Evidence(List.of(), Map.of(), Optional.of(new ActorReadReport(reads)));
    }
    private static List<ActorReadReport.Read> with(int ordinal, ActorReadReport.Read replacement) {
        var all = new ArrayList<ActorReadReport.Read>();
        for (var r : complete()) all.add(r.action().equals(ActionId.generated(ordinal)) ? replacement : r);
        return all;
    }
    private static List<ActorReadReport.Read> without(int ordinal) {
        return complete().stream().filter(r -> !r.action().equals(ActionId.generated(ordinal))).toList();
    }
    private static boolean passes(List<ActorReadReport.Read> reads) { return ORACLE.evaluate(evidence(reads)).passed(); }
    private static void check(boolean condition) { if (!condition) throw new AssertionError(); }
    private static void invalid(Runnable action) {
        try { action.run(); } catch (AssertionEvidenceException expected) { return; }
        throw new AssertionError("a read that was not reported was judged");
    }

    @Test void completeMatchingReadsPassWithOffsetGapsAndExtraRecordsAfterThePrefix() {
        check(passes(complete()));
        var extra = new ArrayList<>(List.of(matching()));
        extra.add(seen("t", 0, 3, null, "late"));
        extra.add(seen("t", 2, 0, null, "other partition"));
        check(passes(with(4, readback(U, extra.toArray(new ActorReadReport.ObservedRecord[0])))));
    }

    @Test void aReadThatWasNotReportedIsInvalidNeverAPass() {
        invalid(() -> ORACLE.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
        for (int ordinal : List.of(4, 6, 8, 9)) invalid(() -> ORACLE.evaluate(evidence(without(ordinal))));
        var sends = new KafkaWorkloadReport(List.of(), KafkaWorkloadReport.DeliverySemantics.EXACTLY_ONCE);
        invalid(() -> ORACLE.evaluate(new Evidence(List.of(), Map.of(), Optional.of(sends))));
    }

    @Test void aReadReportedAtAnotherActionOrdinalIsNotTheDeclaredRead() {
        invalid(() -> ORACLE.evaluate(evidence(with(4, read(5, Kind.READBACK, U, 0, matching())))));
    }

    @Test void aReadOfAnotherKindIsNotTheDeclaredRead() {
        invalid(() -> ORACLE.evaluate(evidence(with(9, read(9, Kind.READ_WINDOW, C, 1000)))));
    }

    @Test void aDifferingReadbackFailsWhetherPartialOrWrongOrAnotherIsolation() {
        check(!passes(with(4, readback(U, seen("t", 0, 0, null, "a"), seen("t", 1, 0, "k", "c")))));       // partial
        check(!passes(with(4, readback(U, seen("t", 0, 0, null, "a"), seen("t", 0, 2, "", "x"), seen("t", 1, 0, "k", "c")))));  // value
        check(!passes(with(4, readback(U, seen("t", 0, 0, null, "a"), seen("t", 0, 1, "", "b"), seen("t", 1, 0, "k", "c")))));  // offset gap moved
        check(!passes(with(4, readback(U, seen("t", 0, 0, "", "a"), seen("t", 0, 2, "", "b"), seen("t", 1, 0, "k", "c")))));    // empty key is not null
        check(!passes(with(4, readback(U, seen("t", 0, 0, null, "a"), seen("t", 0, 2, null, "b"), seen("t", 1, 0, "k", "c"))))); // null key is not empty
        check(!passes(with(4, readback(C, matching()))));                                                                          // isolation
        check(!passes(with(4, readback(U, seen("t", 0, 0, null, "a"), seen("t", 0, 0, null, "a"), seen("t", 0, 2, "", "b"), seen("t", 1, 0, "k", "c")))));
        check(!passes(with(4, readback(U, seen("u", 0, 0, null, "a"), seen("u", 1, 0, "k", "c"), seen("u", 0, 2, "", "b")))));   // another topic
    }

    @Test void everyDeclaredTopicOfAMultiTopicReadIsJudgedOnItsOwn() {
        check(!passes(with(6, topics(seen("x", 0, 0, null, "x0")))));
        check(!passes(with(6, topics(seen("x", 0, 0, null, "x0"), seen("y", 0, 0, null, "other")))));
        check(!passes(with(6, topics(seen("x", 0, 0, null, "y0"), seen("y", 0, 0, null, "x0")))));
        check(!passes(with(6, read(6, Kind.READ_TOPICS, U, 0, seen("x", 0, 0, null, "x0"), seen("y", 0, 0, null, "y0")))));
    }

    @Test void aWindowIsExactAndNoCommittedRecordsMeansNone() {
        check(!passes(with(8, window(seen("t", 0, 0, null, "p")))));
        check(!passes(with(8, window(seen("t", 0, 0, null, "q"), seen("t", 0, 1, null, "p")))));
        check(!passes(with(8, window(seen("t", 0, 0, null, "p"), seen("t", 0, 1, null, "q"), seen("t", 0, 2, null, "extra")))));
        check(!passes(with(8, window(seen("t", 0, 0, null, "p"), seen("t", 0, 1, null, "q"), seen("t", 1, 0, null, "elsewhere")))));
        check(!passes(with(9, read(9, Kind.NO_COMMITTED_RECORDS, C, 1000, seen("t", 1, 0, null, "visible")))));
        check(!passes(with(9, read(9, Kind.NO_COMMITTED_RECORDS, U, 1000))));
    }

    @Test void aMalformedReportIsRefused() {
        for (Runnable bad : List.<Runnable>of(
                () -> new ActorReadReport(List.of()),
                () -> new ActorReadReport(List.of(none(), none())),
                () -> seen("t", -1, 0, null, "a"), () -> seen("t", 0, -1, null, "a"), () -> seen("", 0, 0, null, "a"),
                () -> read(0, Kind.READBACK, U, 0), () -> read(1, Kind.READBACK, U, -1))) {
            try { bad.run(); } catch (IllegalArgumentException | NullPointerException expected) { continue; }
            throw new AssertionError("malformed read accepted");
        }
    }
}
