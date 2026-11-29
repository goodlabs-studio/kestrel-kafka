// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan.Entry;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan.Isolation;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan.Range;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.FaultEvidence;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Outcome;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Provenance;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Role;

/**
 * The negative controls of {@code produce.before-apply-disconnect}: a request that was applied is never read as one that was
 * not, a producer that merely completed is not a fault, and two equal wrong runs are never a conformance. Nothing here needs
 * Docker.
 */
class BeforeApplyDisconnectTest {

    private static final TopicPartition PARTITION = new TopicPartition(BeforeApplyDisconnect.TOPIC, 0);

    private static PhysicalLogScan.Result scan(long end, Entry... entries) {
        return PhysicalLogScan.of(Isolation.PHYSICAL_APPEND, List.of(new Range(BeforeApplyDisconnect.TOPIC, 0, 0, end)),
                Map.of(PARTITION, end), List.of(entries));
    }

    private static BeforeApplyDisconnect.Facts good() {
        return new BeforeApplyDisconnect.Facts(true, true, true, true, 0, 0, 1, scan(1, new Entry(BeforeApplyDisconnect.TOPIC, 0, 0, "recovered")), true);
    }

    private static RunRecord record(Role role, SideRunner.Executed executed) {
        return new RunRecord(role, new Provenance("0.1.0", role == Role.REFERENCE ? "apache-kafka" : "kfake", "1", "3.9.0", "profile",
                "kafka-clients", "3.9.0", BeforeApplyDisconnect.clientConfig()), BeforeApplyDisconnect.SCENARIO, BeforeApplyDisconnect.VARIANT,
                Outcome.PASSED, executed.traceComplete(), executed.faultEvidence(), BeforeApplyDisconnect.MECHANISM, executed.observables());
    }

    private static Comparison.Result compare(BeforeApplyDisconnect.Facts reference, BeforeApplyDisconnect.Facts subject) {
        return Comparison.compare(record(Role.REFERENCE, BeforeApplyDisconnect.observe(reference)),
                record(Role.SUBJECT, BeforeApplyDisconnect.observe(subject)), BeforeApplyDisconnect.contract());
    }

    @Test
    void twoRunsThatEachShowTheWholeContractAreReproduced() {
        assertThat(compare(good(), good()).fidelity()).isEqualTo(FidelityClass.REPRODUCED);
        assertThat(BeforeApplyDisconnect.observe(good()).faultEvidence()).isEqualTo(FaultEvidence.ESTABLISHED);
    }

    @Test
    void aRequestThatWasAppliedBeforeTheConnectionWasCutIsNotOneThatWasNeverApplied() {
        // the producer was told it failed, but the log already held the record: applied and unacknowledged, not "never applied"
        BeforeApplyDisconnect.Facts applied = new BeforeApplyDisconnect.Facts(true, true, true, true, 1, 1, 2,
                scan(2, new Entry(BeforeApplyDisconnect.TOPIC, 0, 0, "dropped"), new Entry(BeforeApplyDisconnect.TOPIC, 0, 1, "recovered")), true);

        Comparison.Result result = compare(applied, applied);

        assertThat(result.conforms()).isFalse();
        assertThat(result.cause()).isEqualTo(Comparison.Cause.REFERENCE_EXPECTATION_NOT_MET);
    }

    @Test
    void aSubjectThatAppliedTheRequestWhereTheReferenceNeverDidIsAGenuineDivergence() {
        BeforeApplyDisconnect.Facts applied = new BeforeApplyDisconnect.Facts(true, true, true, true, 1, 1, 2,
                scan(2, new Entry(BeforeApplyDisconnect.TOPIC, 0, 0, "dropped"), new Entry(BeforeApplyDisconnect.TOPIC, 0, 1, "recovered")), true);

        assertThat(compare(good(), applied).fidelity()).isEqualTo(FidelityClass.DIVERGENT);
    }

    @Test
    void noFaultIsNeverAConformanceAndAProducerThatWasNotToldOfAFailureIsNotOne() {
        BeforeApplyDisconnect.Facts noFault = new BeforeApplyDisconnect.Facts(false, false, false, false, 1, 1, 2,
                scan(2, new Entry(BeforeApplyDisconnect.TOPIC, 0, 0, "dropped"), new Entry(BeforeApplyDisconnect.TOPIC, 0, 1, "recovered")), true);
        BeforeApplyDisconnect.Facts completed = new BeforeApplyDisconnect.Facts(true, true, true, false, 0, 0, 1,
                scan(1, new Entry(BeforeApplyDisconnect.TOPIC, 0, 0, "recovered")), true);

        assertThat(BeforeApplyDisconnect.observe(noFault).faultEvidence()).isEqualTo(FaultEvidence.NOT_ESTABLISHED);
        assertThat(compare(noFault, noFault).conforms()).isFalse();
        assertThat(BeforeApplyDisconnect.observe(completed).faultEvidence()).isEqualTo(FaultEvidence.NOT_ESTABLISHED);
        assertThat(compare(completed, completed).conforms()).isFalse();
    }

    @Test
    void anIncompleteScanIsNeverAVerdict() {
        BeforeApplyDisconnect.Facts partial = new BeforeApplyDisconnect.Facts(true, true, true, true, 0, 0, 1,
                PhysicalLogScan.of(Isolation.PHYSICAL_APPEND, List.of(new Range(BeforeApplyDisconnect.TOPIC, 0, 0, 1)), Map.of(PARTITION, 0L), List.of()), true);

        assertThat(BeforeApplyDisconnect.observe(partial).traceComplete()).isFalse();
        assertThat(compare(partial, good()).fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
    }
}
