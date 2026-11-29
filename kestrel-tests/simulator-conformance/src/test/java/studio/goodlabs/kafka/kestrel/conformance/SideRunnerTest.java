// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.FaultEvidence;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Outcome;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Provenance;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Role;

/** A side that throws still leaves a record, a verdict and a report. Nothing here needs Docker. */
class SideRunnerTest {

    private static final Comparison.Contract CONTRACT = new Comparison.Contract(Set.of("acked"), Map.of("acked", "3"));

    private static Provenance provenance() {
        return new Provenance("0.1.0", "kfake", "1", "3.9.0", "profile", "kafka-clients", "3.9.0", Map.of("acks", "all"));
    }

    private static SideRunner.Identity identity(Role role) {
        return new SideRunner.Identity(role, "produce.acked-durable", "default", "none", FaultEvidence.NOT_REQUIRED);
    }

    @Test
    void aWorkloadThatReturnsIsAPassedRunWithItsObservations() {
        RunRecord run = SideRunner.run(identity(Role.SUBJECT), SideRunnerTest::provenance, () -> Map.of("acked", "3"));
        assertThat(run.outcome()).isEqualTo(Outcome.PASSED);
        assertThat(run.traceComplete()).isTrue();
        assertThat(run.observables()).containsEntry("acked", "3");
    }

    @Test
    void aWorkloadThatThrowsIsAnInfrastructureErrorThatKeepsTheErrorAsEvidence() {
        RunRecord run = SideRunner.run(identity(Role.REFERENCE), SideRunnerTest::provenance, () -> {
            throw new IllegalStateException("could not create the topic", new java.io.IOException("broker unreachable"));
        });
        assertThat(run.outcome()).isEqualTo(Outcome.INFRASTRUCTURE_ERROR);
        assertThat(run.traceComplete()).isFalse();
        assertThat(run.observables()).containsEntry("error-stage", "workload");
        assertThat(run.observables().get("error")).contains("could not create the topic");
        assertThat(run.observables().get("error-cause")).contains("broker unreachable");
    }

    @Test
    void aCleanupThatThrowsAfterASuccessfulWorkloadIsNeverACleanRunButKeepsTheObservations(@TempDir Path dir) throws Exception {
        RunRecord run = SideRunner.run(identity(Role.SUBJECT), SideRunnerTest::provenance, () -> Map.of("acked", "3"), () -> {
            throw new IllegalStateException("the session could not be closed: sidecar unreachable");
        });
        assertThat(run.outcome()).isEqualTo(Outcome.INFRASTRUCTURE_ERROR);
        assertThat(run.traceComplete()).isFalse();
        assertThat(run.observables()).containsEntry("acked", "3").containsEntry("error-stage", "cleanup");
        assertThat(run.observables().get("cleanup-error")).contains("sidecar unreachable");
        // the comparison still has a verdict and a report, and the verdict is not a conformance
        RunRecord reference = SideRunner.run(identity(Role.REFERENCE), SideRunnerTest::provenance, () -> Map.of("acked", "3"));
        Comparison.Result result = Comparison.compare(reference, run, CONTRACT);
        assertThat(result.conforms()).isFalse();
        assertThat(result.cause()).isEqualTo(Comparison.Cause.VOID_RUN);
        assertThat(ConformanceReport.write(dir, reference, run, result)).exists();
    }

    @Test
    void aCleanupThatThrowsAfterAFailedWorkloadKeepsBothErrors() {
        RunRecord run = SideRunner.run(identity(Role.SUBJECT), SideRunnerTest::provenance, () -> {
            throw new IllegalStateException("workload broke");
        }, () -> {
            throw new IllegalStateException("close broke");
        });
        assertThat(run.outcome()).isEqualTo(Outcome.INFRASTRUCTURE_ERROR);
        assertThat(run.observables()).containsEntry("error-stage", "workload");
        assertThat(run.observables().get("error")).contains("workload broke");
        assertThat(run.observables().get("cleanup-error")).contains("close broke");
    }

    @Test
    void theCleanupRunsAfterAFailedWorkloadToo() {
        boolean[] closed = new boolean[1];
        SideRunner.run(identity(Role.SUBJECT), SideRunnerTest::provenance, () -> {
            throw new IllegalStateException("workload broke");
        }, () -> closed[0] = true);
        assertThat(closed[0]).isTrue();
    }

    @Test
    void provenanceThatCannotBeReadIsAnInfrastructureErrorToo() {
        RunRecord run = SideRunner.run(identity(Role.REFERENCE), () -> {
            throw new IllegalStateException("could not read the broker's profile");
        }, () -> Map.of("acked", "3"));
        assertThat(run.outcome()).isEqualTo(Outcome.INFRASTRUCTURE_ERROR);
        assertThat(run.observables()).containsEntry("error-stage", "provenance");
    }

    @Test
    void aReferenceThatCouldNotRunIsInconclusiveNeverASimulatorDivergenceAndItsEvidenceIsWritten(@TempDir Path dir) throws Exception {
        RunRecord reference = SideRunner.run(identity(Role.REFERENCE), SideRunnerTest::provenance, () -> {
            throw new IllegalStateException("the container did not start");
        });
        RunRecord subject = SideRunner.run(identity(Role.SUBJECT), SideRunnerTest::provenance, () -> Map.of("acked", "3"));
        Comparison.Result result = Comparison.compare(reference, subject, CONTRACT);
        Path written = ConformanceReport.write(dir, reference, subject, result);

        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.VOID_RUN);
        assertThat(result.conforms()).isFalse();
        String json = Files.readString(written);
        assertThat(json).contains("\"fidelity\": \"Inconclusive\"").contains("INFRASTRUCTURE_ERROR").contains("the container did not start");
    }

    @Test
    void aSubjectThatCouldNotRunIsAlsoVoidAndNotADivergence() {
        RunRecord reference = SideRunner.run(identity(Role.REFERENCE), SideRunnerTest::provenance, () -> Map.of("acked", "3"));
        RunRecord subject = SideRunner.run(identity(Role.SUBJECT), SideRunnerTest::provenance, () -> {
            throw new IllegalStateException("the sidecar exited");
        });
        assertThat(Comparison.compare(reference, subject, CONTRACT).cause()).isEqualTo(Comparison.Cause.VOID_RUN);
    }
}
