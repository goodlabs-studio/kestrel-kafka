// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.DeliverySemantics;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.InputRecord;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The first oracles (#69). Each is a truth table over the evidence of a run, and each one that cannot decide
 * throws {@link AssertionEvidenceException} (the run is Invalid) instead of returning a pass: a missing,
 * incomplete or too weak witness is never read as "nothing was lost".
 */
class OraclesTest {

    private static final TopicPartition P0 = new TopicPartition("t", 0);
    private static final TopicPartition P1 = new TopicPartition("t", 1);

    private static InputRecord input(String id, TopicPartition p, int sends, boolean acked) {
        return new InputRecord(id, p, sends, acked);
    }

    private static KafkaWorkloadReport report(DeliverySemantics semantics, InputRecord... inputs) {
        return new KafkaWorkloadReport(List.of(inputs), semantics);
    }

    private static StateValue.LogRecord record(long offset, String key) {
        return new StateValue.LogRecord(offset, key.getBytes(StandardCharsets.UTF_8), new byte[] {1});
    }

    private static StateSnapshot log(TopicPartition p, boolean complete, ReadIsolation isolation, String... keys) {
        List<StateValue.LogRecord> records = new ArrayList<>();
        for (int i = 0; i < keys.length; i++) {
            records.add(record(i, keys[i]));
        }
        return new StateSnapshot(
                new StateQuery.LogRead(p, 1000, isolation),
                new StateAnswer.Present(new StateValue.LogValue(0, keys.length, records, complete)),
                OptionalLong.empty(),
                ConsistencyGuarantee.UNORDERED,
                "test");
    }

    private static Evidence evidence(KafkaWorkloadReport report, Map<String, StateSnapshot> witnesses) {
        return new Evidence(List.of(), witnesses, Optional.of(report));
    }

    // --- no loss ---

    @Test
    void everyAcknowledgedInputIsInTheLogSoNothingWasLost() {
        NoLossOracle oracle = new NoLossOracle(List.of("p0"));

        AssertionResult result = oracle.evaluate(evidence(
                report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 1, true), input("b", P0, 2, false)),
                Map.of("p0", log(P0, true, ReadIsolation.READ_UNCOMMITTED, "a"))));

        assertThat(result.passed()).as("b was never acknowledged, so its absence is no loss").isTrue();
    }

    @Test
    void anAcknowledgedInputMissingFromTheLogIsLossAndNamesIt() {
        NoLossOracle oracle = new NoLossOracle(List.of("p0"));

        AssertionResult result = oracle.evaluate(evidence(
                report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 1, true), input("b", P0, 1, true)),
                Map.of("p0", log(P0, true, ReadIsolation.READ_UNCOMMITTED, "a"))));

        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("b").doesNotContain("[a");
    }

    @Test
    void aDuplicateOfAnotherInputDoesNotHideALoss() {
        // a count of records would be 2 = 2 acknowledged inputs; identities are what show b is missing.
        NoLossOracle oracle = new NoLossOracle(List.of("p0"));

        AssertionResult result = oracle.evaluate(evidence(
                report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 2, true), input("b", P0, 1, true)),
                Map.of("p0", log(P0, true, ReadIsolation.READ_UNCOMMITTED, "a", "a"))));

        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("b");
    }

    @Test
    void aLogReadThatStoppedAtItsBoundCannotShowALossOrItsAbsence() {
        NoLossOracle oracle = new NoLossOracle(List.of("p0"));

        assertThatThrownBy(() -> oracle.evaluate(evidence(
                        report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 1, true)),
                        Map.of("p0", log(P0, false, ReadIsolation.READ_UNCOMMITTED, "a")))))
                .isInstanceOf(AssertionEvidenceException.class)
                .hasMessageContaining("stopped at its bound");
    }

    @Test
    void anAcknowledgedInputOnAPartitionNoWitnessCoversIsNotDecidedByAnother() {
        NoLossOracle oracle = new NoLossOracle(List.of("p0"));

        assertThatThrownBy(() -> oracle.evaluate(evidence(
                        report(DeliverySemantics.AT_LEAST_ONCE, input("a", P1, 1, true)),
                        Map.of("p0", log(P0, true, ReadIsolation.READ_UNCOMMITTED, "a")))))
                .isInstanceOf(AssertionEvidenceException.class)
                .hasMessageContaining("t-1");
    }

    @Test
    void exactlyOnceIsNotShownByAReadThatSeesUncommittedRecords() {
        NoLossOracle oracle = new NoLossOracle(List.of("p0"));

        assertThatThrownBy(() -> oracle.evaluate(evidence(
                        report(DeliverySemantics.EXACTLY_ONCE, input("a", P0, 1, true)),
                        Map.of("p0", log(P0, true, ReadIsolation.READ_UNCOMMITTED, "a")))))
                .isInstanceOf(AssertionEvidenceException.class)
                .hasMessageContaining("READ_COMMITTED");
    }

    @Test
    void aWorkloadThatAcknowledgedNothingProvesNothingAboutLoss() {
        NoLossOracle oracle = new NoLossOracle(List.of("p0"));

        assertThatThrownBy(() -> oracle.evaluate(evidence(
                        report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 1, false)),
                        Map.of("p0", log(P0, true, ReadIsolation.READ_UNCOMMITTED)))))
                .isInstanceOf(AssertionEvidenceException.class)
                .hasMessageContaining("acknowledged nothing");
    }

    @Test
    void theOracleDeclaresTheLogWitnessesItReadsSoAnUnsupportedBackendIsRefusedBeforeProvisioning() {
        NoLossOracle oracle = new NoLossOracle(List.of("p0", "p1"));

        assertThat(oracle.witnesses()).extracting(EvidenceAssertion.WitnessRequirement::kind).containsOnly("log");
        assertThat(oracle.requiresWorkload()).isTrue();
        assertThat(oracle.requires().toString()).contains("state.read.log");
    }

    // --- no unjustified duplicates ---

    @Test
    void retriesJustifyAsManyCopiesAsTheRecordWasSent() {
        NoUnjustifiedDuplicatesOracle oracle = new NoUnjustifiedDuplicatesOracle(List.of("p0"));

        AssertionResult result = oracle.evaluate(evidence(
                report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 2, true)),
                Map.of("p0", log(P0, true, ReadIsolation.READ_UNCOMMITTED, "a", "a"))));

        assertThat(result.passed()).isTrue();
    }

    @Test
    void moreCopiesThanSendsIsAnUnjustifiedDuplicate() {
        NoUnjustifiedDuplicatesOracle oracle = new NoUnjustifiedDuplicatesOracle(List.of("p0"));

        AssertionResult result = oracle.evaluate(evidence(
                report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 2, true)),
                Map.of("p0", log(P0, true, ReadIsolation.READ_UNCOMMITTED, "a", "a", "a"))));

        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("a").contains("3").contains("2");
    }

    @Test
    void exactlyOnceJustifiesNoDuplicateEvenWhenTheRecordWasRetried() {
        NoUnjustifiedDuplicatesOracle oracle = new NoUnjustifiedDuplicatesOracle(List.of("p0"));

        AssertionResult result = oracle.evaluate(evidence(
                report(DeliverySemantics.EXACTLY_ONCE, input("a", P0, 3, true)),
                Map.of("p0", log(P0, true, ReadIsolation.READ_COMMITTED, "a", "a"))));

        assertThat(result.passed()).isFalse();
    }

    @Test
    void anIncompleteLogCannotShowTheAbsenceOfDuplicates() {
        NoUnjustifiedDuplicatesOracle oracle = new NoUnjustifiedDuplicatesOracle(List.of("p0"));

        assertThatThrownBy(() -> oracle.evaluate(evidence(
                        report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 1, true)),
                        Map.of("p0", log(P0, false, ReadIsolation.READ_UNCOMMITTED, "a")))))
                .isInstanceOf(AssertionEvidenceException.class);
    }

    // --- fault effectiveness ---

    private static ScenarioEvent.FaultApplied applied(String rule) {
        return new ScenarioEvent.FaultApplied(
                new EventId("e-1"), 1, Instant.EPOCH, new RuleId(rule), new RequestId("req-1"),
                RequestPhase.BEFORE_APPLY, "return-error", Optional.of(new EventId("e-0")));
    }

    private static Evidence withTrace(List<ScenarioEvent> trace, KafkaWorkloadReport report) {
        return new Evidence(trace, Map.of(), Optional.of(report));
    }

    @Test
    void aFaultThatWasAppliedAndChangedWhatTheClientSawIsEffective() {
        FaultEffectivenessOracle oracle = new FaultEffectivenessOracle(List.of("fault"));

        AssertionResult result = oracle.evaluate(withTrace(
                List.of(applied("fault")), report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 2, true))));

        assertThat(result.passed()).isTrue();
    }

    @Test
    void aFaultThatLeftNoMarkOnTheClientIsAnIneffectiveTestNotAProductFailure() {
        FaultEffectivenessOracle oracle = new FaultEffectivenessOracle(List.of("fault"));

        assertThatThrownBy(() -> oracle.evaluate(withTrace(
                        List.of(applied("fault")), report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 1, true)))))
                .isInstanceOf(AssertionEvidenceException.class)
                .hasMessageContaining("no effect");
    }

    @Test
    void aFaultTheBackendNeverAppliedIsAnIneffectiveTest() {
        FaultEffectivenessOracle oracle = new FaultEffectivenessOracle(List.of("fault"));

        assertThatThrownBy(() -> oracle.evaluate(withTrace(
                        List.of(applied("another")), report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 2, true)))))
                .isInstanceOf(AssertionEvidenceException.class)
                .hasMessageContaining("fault");
    }

    @Test
    void anUnacknowledgedInputIsAClientVisibleEffectToo() {
        FaultEffectivenessOracle oracle = new FaultEffectivenessOracle(List.of("fault"));

        AssertionResult result = oracle.evaluate(withTrace(
                List.of(applied("fault")), report(DeliverySemantics.AT_LEAST_ONCE, input("a", P0, 1, false))));

        assertThat(result.passed()).isTrue();
    }
}
