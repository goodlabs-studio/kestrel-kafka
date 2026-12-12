// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;

class ExactLogOracleTest {
    private static final TopicPartition TP = new TopicPartition("t", 0);
    private static final StateValue.LogRecord A = new StateValue.LogRecord(0, null, new byte[0]);
    private static final StateValue.LogRecord B = new StateValue.LogRecord(2, new byte[0], null);
    private static final ExactLogOracle ORACLE = new ExactLogOracle(WitnessRef.log("log"), TP, 0, 4, List.of(A, B));

    private static Evidence evidence(List<StateValue.LogRecord> records, boolean complete, long end) {
        return new Evidence(List.of(), Map.of("log", StateSnapshot.unordered(new StateQuery.LogRead(TP, 10, ReadIsolation.READ_COMMITTED),
                new StateValue.LogValue(0, end, records, complete), "test")), Optional.empty());
    }
    private static void check(boolean condition) { if (!condition) throw new AssertionError(); }
    private static void invalid(Runnable action) {
        try { action.run(); } catch (AssertionEvidenceException expected) { return; }
        throw new AssertionError("indeterminate evidence was judged");
    }
    @Test void exactContentsWithControlOffsetGapsPass() {
        check(ORACLE.evaluate(evidence(List.of(A, B), true, 4)).passed());
    }
    @Test void missingExtraWrongBytesAndWrongBoundaryFail() {
        check(!ORACLE.evaluate(evidence(List.of(A), true, 4)).passed());
        check(!ORACLE.evaluate(evidence(List.of(A, B, new StateValue.LogRecord(3, null, null)), true, 4)).passed());
        check(!ORACLE.evaluate(evidence(List.of(new StateValue.LogRecord(0, new byte[0], new byte[0]), B), true, 4)).passed());
        check(!ORACLE.evaluate(evidence(List.of(A, B), true, 5)).passed());
    }
    @Test void terminalSuccessCannotHideAnIncorrectIntermediateLog() {
        var recipe = studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate(
                studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.PRODUCE, "10", Map.of());
        var exact = recipe.scenario().assertions().stream().filter(ExactLogOracle.class::isInstance)
                .map(ExactLogOracle.class::cast).toList();
        var terminal = exact.stream().filter(x -> x.witness().name().equals("records")).findFirst().orElseThrow();
        var intermediate = exact.stream().filter(x -> x.witness().name().equals("retry-records")).findFirst().orElseThrow();
        var query = new StateQuery.LogRead(TP, 32, ReadIsolation.READ_UNCOMMITTED);
        var good = StateSnapshot.unordered(query, new StateValue.LogValue(0, 3, terminal.records(), true), "test");
        var wrong = StateSnapshot.unordered(query, new StateValue.LogValue(0, 2,
                List.of(intermediate.records().get(0), new StateValue.LogRecord(1, null, new byte[]{9})), true), "test");
        var evidence = new Evidence(List.of(), Map.of("records", good, "retry-records", wrong), Optional.empty());
        check(terminal.evaluate(evidence).passed());
        check(!intermediate.evaluate(evidence).passed());
    }
    @Test void incompleteOrMalformedEvidenceIsNeverDecided() {
        invalid(() -> ORACLE.evaluate(evidence(List.of(A, B), false, 4)));
        invalid(() -> ORACLE.evaluate(evidence(List.of(A, A), true, 4)));
        invalid(() -> ORACLE.evaluate(evidence(List.of(A, new StateValue.LogRecord(4, null, null)), true, 4)));
    }
}
