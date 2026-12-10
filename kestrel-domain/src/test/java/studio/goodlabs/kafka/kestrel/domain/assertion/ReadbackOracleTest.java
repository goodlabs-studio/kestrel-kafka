// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/** #455: a required client readback that is missing never passes; a differing one fails; a matching one passes. */
class ReadbackOracleTest {
    private static final ReadbackOracle ORACLE = new ReadbackOracle(List.of(new ReadbackOracle.Expected(0, ReadIsolation.READ_UNCOMMITTED,
            List.of(new ReadbackOracle.ExpectedRecord(0, 0, null, "a"), new ReadbackOracle.ExpectedRecord(0, 2, "", "b"),
                    new ReadbackOracle.ExpectedRecord(1, 0, "k", "c")))));

    private static ReadbackReport.ObservedRecord seen(int p, long o, String k, String v) {
        return new ReadbackReport.ObservedRecord(p, o, k, v);
    }
    private static List<ReadbackReport.ObservedRecord> matching() {
        return List.of(seen(0, 0, null, "a"), seen(1, 0, "k", "c"), seen(0, 2, "", "b"));
    }
    private static Evidence evidence(ReadIsolation isolation, List<ReadbackReport.ObservedRecord> records) {
        return new Evidence(List.of(), Map.of(), Optional.of(new ReadbackReport(List.of(new ReadbackReport.Observation(0, isolation, records)))));
    }
    private static boolean passes(ReadIsolation isolation, List<ReadbackReport.ObservedRecord> records) {
        return ORACLE.evaluate(evidence(isolation, records)).passed();
    }
    private static void check(boolean condition) { if (!condition) throw new AssertionError(); }
    private static void missing(Runnable action) {
        try { action.run(); } catch (AssertionEvidenceException expected) { return; }
        throw new AssertionError("absent readback was judged");
    }

    @Test void matchingReadbackPassesWithOffsetGapsAndExtraRecords() {
        check(passes(ReadIsolation.READ_UNCOMMITTED, matching()));
        var extra = new ArrayList<>(matching());
        extra.add(seen(0, 3, null, "late"));
        extra.add(seen(2, 0, null, "other"));
        check(passes(ReadIsolation.READ_UNCOMMITTED, extra));
    }

    @Test void nonMatchingReadbackFails() {
        var u = ReadIsolation.READ_UNCOMMITTED;
        check(!passes(u, List.of(seen(0, 0, null, "a"), seen(1, 0, "k", "c"))));
        check(!passes(u, List.of(seen(0, 0, null, "a"), seen(0, 2, "", "x"), seen(1, 0, "k", "c"))));
        check(!passes(u, List.of(seen(0, 0, null, "a"), seen(0, 1, "", "b"), seen(1, 0, "k", "c"))));
        check(!passes(u, List.of(seen(0, 0, "", "a"), seen(0, 2, "", "b"), seen(1, 0, "k", "c"))));
        check(!passes(u, List.of(seen(0, 0, null, "a"), seen(0, 2, null, "b"), seen(1, 0, "k", "c"))));
        check(!passes(ReadIsolation.READ_COMMITTED, matching()));
        check(!passes(u, List.of(seen(0, 0, null, "a"), seen(0, 0, null, "a"), seen(0, 2, "", "b"), seen(1, 0, "k", "c"))));
    }

    @Test void anUnreportedReadbackIsNeverJudged() {
        missing(() -> ORACLE.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
        var otherPhase = new ReadbackReport(List.of(new ReadbackReport.Observation(1, ReadIsolation.READ_UNCOMMITTED, matching())));
        missing(() -> ORACLE.evaluate(new Evidence(List.of(), Map.of(), Optional.of(otherPhase))));
        var sends = new KafkaWorkloadReport(List.of(), KafkaWorkloadReport.DeliverySemantics.EXACTLY_ONCE);
        missing(() -> ORACLE.evaluate(new Evidence(List.of(), Map.of(), Optional.of(sends))));
    }

    @Test void aDuplicatePhaseObservationIsMalformed() {
        try {
            new ReadbackReport(List.of(new ReadbackReport.Observation(0, ReadIsolation.READ_COMMITTED, List.of()),
                    new ReadbackReport.Observation(0, ReadIsolation.READ_COMMITTED, List.of())));
        } catch (IllegalArgumentException expected) { return; }
        throw new AssertionError("duplicate phase accepted");
    }
}
