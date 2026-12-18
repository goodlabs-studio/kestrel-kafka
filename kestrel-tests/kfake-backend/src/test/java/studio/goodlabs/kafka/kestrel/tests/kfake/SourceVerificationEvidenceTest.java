// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.SourceVerification;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The source-verification status of a revision, the second of the three separate statuses of the qualification report (S15): derived from the
 * revision's own plan and from the recorded evidence of passing contract tests, and from nothing else. The controls change the evidence only.
 */
class SourceVerificationEvidenceTest {
    /** A registered revision with at least two operation kinds, so that removing one leaves the others verified. */
    private static Catalogue.Entry entryWithSeveralKinds() {
        return Catalogue.list().stream().filter(e -> SourceVerificationEvidence.kindsOf(e).size() >= 2).findFirst().orElseThrow();
    }

    private static SourceVerificationEvidence evidence(Set<String> kinds) { return new SourceVerificationEvidence(Optional.of(kinds)); }

    @Test void aRevisionWhoseEveryOperationKindHasPassingEvidenceIsVerified() {
        var entry = entryWithSeveralKinds();
        var evidence = evidence(SourceVerificationEvidence.kindsOf(entry));
        assertThat(evidence.statusOf(entry)).isEqualTo(SourceVerification.VERIFIED);
        assertThat(evidence.unverifiedKinds(entry)).isEmpty();
    }

    /** Negative control: the same evidence minus one kind of the plan leaves that kind, by name, unverified. */
    @Test void aRevisionWithOneOperationKindLackingEvidenceIsUnverifiedAndNamesTheKind() {
        var entry = entryWithSeveralKinds();
        var kinds = new TreeSet<>(SourceVerificationEvidence.kindsOf(entry));
        var withheld = kinds.first();
        kinds.remove(withheld);
        var evidence = evidence(kinds);
        assertThat(evidence.statusOf(entry)).isEqualTo(SourceVerification.UNVERIFIED);
        assertThat(evidence.unverifiedKinds(entry)).containsExactly(withheld);
    }

    /** Negative control: evidence that exists and holds nothing is not the same as no evidence: nothing was verified, which is a finding, not an absence. */
    @Test void emptyEvidenceMeansUnverifiedWhileNoEvidenceMeansNotAssessed() {
        var entry = entryWithSeveralKinds();
        assertThat(evidence(Set.of()).statusOf(entry)).isEqualTo(SourceVerification.UNVERIFIED);
        assertThat(new SourceVerificationEvidence(Optional.empty()).statusOf(entry)).isEqualTo(SourceVerification.NOT_ASSESSED);
    }

    @Test void theEvidenceIsReadFromTheFileOfPassingTestsAndAMissingFileIsNoEvidence(@TempDir Path directory) throws IOException {
        var entry = entryWithSeveralKinds();
        var file = directory.resolve("source-verified-kinds.txt");
        assertThat(SourceVerificationEvidence.read(file).statusOf(entry)).as("no file, no evidence").isEqualTo(SourceVerification.NOT_ASSESSED);
        Files.write(file, SourceVerificationEvidence.kindsOf(entry));
        assertThat(SourceVerificationEvidence.read(file).statusOf(entry)).isEqualTo(SourceVerification.VERIFIED);
    }
}
