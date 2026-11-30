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
 * The negative controls of {@code produce.lost-ack-retry} (RK-N1 to RK-N6, RK-05): what a run must not be allowed to claim,
 * decided on records made from facts, so no Docker daemon is involved. The facts of the passing runs are the shape the real
 * and the simulated sides produce; each control changes exactly one thing.
 */
class LostAckRetryTest {

    private static final TopicPartition PARTITION = new TopicPartition(LostAckRetry.TOPIC, 0);

    private static PhysicalLogScan.Result scan(boolean complete, Entry... entries) {
        long covered = complete ? 2 : 1;
        return PhysicalLogScan.of(Isolation.PHYSICAL_APPEND, List.of(new Range(LostAckRetry.TOPIC, 0, 0, 2)),
                Map.of(PARTITION, covered), List.of(entries));
    }

    private static Entry entry(long offset, String id) {
        return new Entry(LostAckRetry.TOPIC, 0, offset, id);
    }

    private static LostAckRetry.Facts good() {
        return new LostAckRetry.Facts(true, true, true, true, true, List.of(0L, 1L), true, 0, 2,
                scan(true, entry(0, "once"), entry(1, "next")), true);
    }

    private static Provenance provenance(String backend) {
        return new Provenance("0.1.0", backend, "1", "3.9.0", "profile", "kafka-clients", "3.9.0", LostAckRetry.clientConfig());
    }

    private static RunRecord record(Role role, SideRunner.Executed executed) {
        return new RunRecord(role, provenance(role == Role.REFERENCE ? "apache-kafka" : "kfake"), LostAckRetry.SCENARIO,
                LostAckRetry.VARIANT, Outcome.PASSED, executed.traceComplete(), executed.faultEvidence(), LostAckRetry.MECHANISM,
                executed.observables());
    }

    private static Comparison.Result compare(LostAckRetry.Facts reference, LostAckRetry.Facts subject) {
        return Comparison.compare(record(Role.REFERENCE, LostAckRetry.observe(reference)),
                record(Role.SUBJECT, LostAckRetry.observe(subject)), LostAckRetry.contract());
    }

    private static LostAckRetry.Facts without(java.util.function.UnaryOperator<LostAckRetry.Facts> change) {
        return change.apply(good());
    }

    @Test
    void twoRunsThatEachShowTheWholeContractAreReproducedWhenTheyUseTheSameMechanism() {
        Comparison.Result result = compare(good(), good());

        assertThat(result.fidelity()).isEqualTo(FidelityClass.REPRODUCED);
        assertThat(LostAckRetry.observe(good()).faultEvidence()).isEqualTo(FaultEvidence.ESTABLISHED);
    }

    @Test
    void noFaultIsNeverAConformance() {
        // RK-N1: nothing was withheld, the producer was simply acknowledged.
        LostAckRetry.Facts noFault = new LostAckRetry.Facts(true, false, false, false, false, List.of(0L, 1L), true, 0, 2,
                scan(true, entry(0, "once"), entry(1, "next")), true);

        assertThat(LostAckRetry.observe(noFault).faultEvidence()).isEqualTo(FaultEvidence.NOT_ESTABLISHED);
        assertThat(compare(noFault, noFault).conforms()).as("two runs without the fault agree and prove nothing").isFalse();
        assertThat(compare(noFault, noFault).fidelity()).isNotEqualTo(FidelityClass.REPRODUCED);
    }

    @Test
    void theWrongPhaseIsNotALostAcknowledgment() {
        // RK-N2: a disconnect before the request was applied also ends with one record after a retry, but no response was
        // ever withheld, so nothing shows the write was applied and its acknowledgment lost.
        LostAckRetry.Facts beforeApply = new LostAckRetry.Facts(true, false, false, true, true, List.of(0L, 1L), true, 0, 2,
                scan(true, entry(0, "once"), entry(1, "next")), true);

        assertThat(LostAckRetry.observe(beforeApply).faultEvidence()).isEqualTo(FaultEvidence.NOT_ESTABLISHED);
        assertThat(compare(beforeApply, beforeApply).conforms()).isFalse();
    }

    @Test
    void faultEvidenceThatIsMissingFromARecordIsNotAPass() {
        // RK-N3: the record carries no statement about the withheld response at all.
        RunRecord stripped = record(Role.REFERENCE, LostAckRetry.observe(good()));
        Map<String, String> without = new java.util.HashMap<>(stripped.observables());
        without.remove("ack-withheld-never-written");
        RunRecord reference = new RunRecord(Role.REFERENCE, stripped.provenance(), stripped.scenarioId(), stripped.variant(),
                Outcome.PASSED, true, FaultEvidence.ESTABLISHED, stripped.mechanism(), without);

        Comparison.Result result = Comparison.compare(reference, record(Role.SUBJECT, LostAckRetry.observe(good())), LostAckRetry.contract());

        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.INVARIANT_NOT_OBSERVED);
    }

    @Test
    void aProducerThatIsNotIdempotentCannotSatisfyTheScenarioWhateverTheLogShows() {
        // RK-N4a: the precondition is read from what the interposer or the backend saw on the wire, not from configuration.
        LostAckRetry.Facts plain = without(f -> new LostAckRetry.Facts(false, f.responseWithheld(), f.withheldNeverWritten(),
                f.retried(), f.retrySameIdentity(), f.ackedOffsets(), f.progressedAfterRecovery(), f.initialEnd(), f.end(),
                f.scan(), f.eventsComplete()));

        assertThat(compare(plain, plain).conforms()).isFalse();
        assertThat(compare(plain, plain).cause()).isEqualTo(Comparison.Cause.REFERENCE_EXPECTATION_NOT_MET);
    }

    @Test
    void twoRunsThatBothStoreTheRecordTwiceAreNeverReproduced() {
        // RK-N4b: a duplicate in the log is a violation of the invariant, and two equal violations are not a conformance. Nothing
        // here claims a non-idempotent producer must duplicate: this is only what a scan that shows two copies is judged as.
        LostAckRetry.Facts twice = without(f -> new LostAckRetry.Facts(true, true, true, true, true, List.of(0L, 2L), true, 0, 3,
                PhysicalLogScan.of(Isolation.PHYSICAL_APPEND, List.of(new Range(LostAckRetry.TOPIC, 0, 0, 3)),
                        Map.of(PARTITION, 3L), List.of(entry(0, "once"), entry(1, "once"), entry(2, "next"))), true));

        Comparison.Result result = compare(twice, twice);

        assertThat(result.fidelity()).isNotEqualTo(FidelityClass.REPRODUCED);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.REFERENCE_EXPECTATION_NOT_MET);
    }

    @Test
    void aSubjectThatStoresTheRecordTwiceWhereTheReferenceStoredItOnceIsAGenuineDivergence() {
        LostAckRetry.Facts twice = without(f -> new LostAckRetry.Facts(true, true, true, true, true, List.of(0L, 2L), true, 0, 3,
                PhysicalLogScan.of(Isolation.PHYSICAL_APPEND, List.of(new Range(LostAckRetry.TOPIC, 0, 0, 3)),
                        Map.of(PARTITION, 3L), List.of(entry(0, "once"), entry(1, "once"), entry(2, "next"))), true));

        Comparison.Result result = compare(good(), twice);

        assertThat(result.fidelity()).as("a valid reference that met its contract and a subject that did not").isEqualTo(FidelityClass.DIVERGENT);
    }

    @Test
    void anIncompleteScanProvesNeitherUniquenessNorTheAbsenceOfLoss() {
        LostAckRetry.Facts incomplete = without(f -> new LostAckRetry.Facts(true, true, true, true, true, List.of(0L, 1L), true, 0, 2,
                scan(false, entry(0, "once")), true));

        assertThat(LostAckRetry.observe(incomplete).traceComplete()).isFalse();
        assertThat(compare(incomplete, good()).fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
    }

    @Test
    void aReferenceThatCouldNotRunIsInconclusiveNeverADivergenceOfTheSimulator() {
        // RK-N5: the cluster did not start, was killed, or its witness could not be read.
        RunRecord reference = SideRunner.runObserved(
                new SideRunner.Identity(Role.REFERENCE, LostAckRetry.SCENARIO, LostAckRetry.VARIANT, LostAckRetry.MECHANISM,
                        FaultEvidence.NOT_ESTABLISHED),
                () -> provenance("apache-kafka"), () -> {
                    throw new IllegalStateException("the real-Kafka reference did not start");
                }, () -> {});

        Comparison.Result result = Comparison.compare(reference, record(Role.SUBJECT, LostAckRetry.observe(good())), LostAckRetry.contract());

        assertThat(reference.outcome()).isEqualTo(Outcome.INFRASTRUCTURE_ERROR);
        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.VOID_RUN);
    }

    @Test
    void aSubjectThatCannotInduceTheFaultIsRefusedAsInapplicableNotCompared() {
        // RK-N6: one side lacks the capability.
        RunRecord reference = record(Role.REFERENCE, LostAckRetry.observe(good()));
        RunRecord subject = new RunRecord(Role.SUBJECT, provenance("kfake"), LostAckRetry.SCENARIO, LostAckRetry.VARIANT,
                Outcome.INAPPLICABLE, true, FaultEvidence.NOT_ESTABLISHED, LostAckRetry.MECHANISM, Map.of());

        assertThat(Comparison.compare(reference, subject, LostAckRetry.contract()).fidelity()).isEqualTo(FidelityClass.INAPPLICABLE);
    }

    @Test
    void theOffsetsOfTheBatchAreContiguousFromTheEndWitnessedBeforeTheFaultAndOnlyThen() {
        LostAckRetry.Facts gap = without(f -> new LostAckRetry.Facts(true, true, true, true, true, List.of(0L, 5L), true, 0, 6,
                PhysicalLogScan.of(Isolation.PHYSICAL_APPEND, List.of(new Range(LostAckRetry.TOPIC, 0, 0, 6)),
                        Map.of(PARTITION, 6L), List.of(entry(0, "once"), entry(5, "next"))), true));

        assertThat(LostAckRetry.observe(gap).observables()).containsEntry("contiguous-from-initial-end", "false");
        assertThat(LostAckRetry.observe(good()).observables()).containsEntry("contiguous-from-initial-end", "true");
    }
}
