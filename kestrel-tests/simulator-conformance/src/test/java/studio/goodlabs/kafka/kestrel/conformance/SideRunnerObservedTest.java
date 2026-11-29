// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.FaultEvidence;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Outcome;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Provenance;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Role;

/**
 * What a side records is decided by what its workload observed, never declared before it ran (#278, #299), and an error
 * the process cannot go on after is never turned into evidence: it propagates after the side released what it opened.
 * Nothing here needs Docker.
 */
class SideRunnerObservedTest {

    private static Provenance provenance() {
        return new Provenance("0.1.0", "kfake", "1", "3.9.0", "profile", "kafka-clients", "3.9.0", Map.of("acks", "all"));
    }

    private static SideRunner.Identity identity() {
        return new SideRunner.Identity(Role.REFERENCE, "produce.lost-ack-retry", "withhold-before-send", "WIRE_LOSS",
                FaultEvidence.NOT_REQUIRED);
    }

    private static SideRunner.Executed executed(FaultEvidence evidence, boolean traceComplete) {
        return new SideRunner.Executed(Map.of("acked", "2"), evidence, traceComplete);
    }

    @Test
    void theFaultEvidenceOfARunIsWhatItsWorkloadEstablishedNotWhatWasDeclaredBeforeItRan() {
        RunRecord established = SideRunner.runObserved(identity(), SideRunnerObservedTest::provenance,
                () -> executed(FaultEvidence.ESTABLISHED, true), () -> {});
        RunRecord absent = SideRunner.runObserved(identity(), SideRunnerObservedTest::provenance,
                () -> executed(FaultEvidence.NOT_ESTABLISHED, true), () -> {});

        assertThat(established.faultEvidence()).isEqualTo(FaultEvidence.ESTABLISHED);
        assertThat(absent.faultEvidence()).as("a fault that did not happen is recorded as such").isEqualTo(FaultEvidence.NOT_ESTABLISHED);
        assertThat(established.outcome()).isEqualTo(Outcome.PASSED);
    }

    @Test
    void aTraceTheWorkloadCouldNotCompleteIsRecordedIncompleteNeverAssumedComplete() {
        RunRecord run = SideRunner.runObserved(identity(), SideRunnerObservedTest::provenance,
                () -> executed(FaultEvidence.ESTABLISHED, false), () -> {});

        assertThat(run.traceComplete()).isFalse();
        assertThat(Comparison.compare(run, subjectOf(run), new Comparison.Contract(java.util.Set.of("acked"), Map.of("acked", "2"))).fidelity())
                .as("an incomplete trace is never a verdict").isEqualTo(FidelityClass.INCONCLUSIVE);
    }

    private static RunRecord subjectOf(RunRecord reference) {
        return new RunRecord(Role.SUBJECT, reference.provenance(), reference.scenarioId(), reference.variant(), Outcome.PASSED, true,
                reference.faultEvidence(), reference.mechanism(), reference.observables());
    }

    @Test
    void anAssertionErrorFromTheWorkloadIsRecordedAsEvidenceLikeAnyOtherFailureOfTheSide() {
        RunRecord run = SideRunner.runObserved(identity(), SideRunnerObservedTest::provenance, () -> {
            throw new AssertionError("the log held the record twice");
        }, () -> {});

        assertThat(run.outcome()).isEqualTo(Outcome.INFRASTRUCTURE_ERROR);
        assertThat(run.observables()).containsEntry("error-stage", "workload");
        assertThat(run.observables().get("error")).contains("the log held the record twice");
    }

    @Test
    void aFatalErrorFromTheWorkloadPropagatesAfterTheSideHasReleasedWhatItOpened() {
        AtomicBoolean cleaned = new AtomicBoolean();

        assertThatThrownBy(() -> SideRunner.runObserved(identity(), SideRunnerObservedTest::provenance, () -> {
            throw new OutOfMemoryError("the heap is exhausted");
        }, () -> cleaned.set(true))).isInstanceOf(OutOfMemoryError.class);

        assertThat(cleaned).as("what the side opened is released even though the process cannot go on").isTrue();
    }

    @Test
    void aFatalErrorFromProvenanceAndOneFromCleanupAlsoPropagate() {
        AtomicBoolean cleaned = new AtomicBoolean();

        assertThatThrownBy(() -> SideRunner.runObserved(identity(), () -> {
            throw new LinkageError("a class changed under the run");
        }, () -> executed(FaultEvidence.ESTABLISHED, true), () -> cleaned.set(true))).isInstanceOf(LinkageError.class);
        assertThat(cleaned).isTrue();

        assertThatThrownBy(() -> SideRunner.runObserved(identity(), SideRunnerObservedTest::provenance,
                () -> executed(FaultEvidence.ESTABLISHED, true), () -> {
                    throw new StackOverflowError();
                })).isInstanceOf(StackOverflowError.class);
    }

    @Test
    void aFatalCleanupErrorDoesNotHideTheFatalErrorOfTheWorkloadItFollowed() {
        assertThatThrownBy(() -> SideRunner.runObserved(identity(), SideRunnerObservedTest::provenance, () -> {
            throw new OutOfMemoryError("first");
        }, () -> {
            throw new StackOverflowError();
        })).isInstanceOf(OutOfMemoryError.class)
                .satisfies(thrown -> assertThat(thrown.getSuppressed()).anyMatch(suppressed -> suppressed instanceof StackOverflowError));
    }

    @Test
    void theExistingEntryPointKeepsItsMeaningAndItsRecord() {
        RunRecord run = SideRunner.run(
                new SideRunner.Identity(Role.SUBJECT, "produce.acked-durable", "default", "none", FaultEvidence.NOT_REQUIRED),
                SideRunnerObservedTest::provenance, () -> Map.of("acked", "3"));

        assertThat(run.outcome()).isEqualTo(Outcome.PASSED);
        assertThat(run.faultEvidence()).isEqualTo(FaultEvidence.NOT_REQUIRED);
        assertThat(run.traceComplete()).isTrue();
    }
}
