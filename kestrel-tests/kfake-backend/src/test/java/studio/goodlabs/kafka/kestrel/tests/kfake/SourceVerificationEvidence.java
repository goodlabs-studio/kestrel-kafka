// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.SourceVerification;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The source-verification status of a catalogue revision (S15, the second of three separate statuses), read from the evidence the executor's
 * own contract tests recorded: the operation kinds whose {@code @SourceVerifies} tests <em>passed</em> in the build, one simple class name per
 * line in the file the build names with {@value #PROPERTY} (written by {@code :kestrel-adapters:kafka-actors:sourceVerification}, which this
 * module's tests depend on). A revision is {@code verified} when every operation kind its plan hands an executor (the engine's own checkpoint
 * and bare wait excluded, as the admission derives them) is in that evidence, and {@code unverified} otherwise; with no evidence supplied at
 * all it is {@code not-assessed}, never silently unverified or verified. The status is derived from the plan and the evidence alone: not from
 * the provider's admission and not from a run.
 */
record SourceVerificationEvidence(Optional<Set<String>> verifiedKinds) {
    static final String PROPERTY = "kestrel.sourceVerification.evidence";

    /** Reads the evidence file the build names; none named, or the file absent, is no evidence (an unreadable one is an error, not an absence). */
    static SourceVerificationEvidence fromBuild() {
        var named = System.getProperty(PROPERTY);
        return named == null || named.isBlank() ? new SourceVerificationEvidence(Optional.empty()) : read(Path.of(named));
    }

    static SourceVerificationEvidence read(Path file) {
        if (!Files.isRegularFile(file)) return new SourceVerificationEvidence(Optional.empty());
        try {
            return new SourceVerificationEvidence(Optional.of(new TreeSet<>(Files.readAllLines(file).stream().map(String::strip).filter(l -> !l.isEmpty()).toList())));
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read the source-verification evidence " + file, e);
        }
    }

    /** The operation kinds a plan hands an executor, by simple class name. */
    static Set<String> kindsOf(Catalogue.Entry entry) {
        var kinds = new TreeSet<String>();
        entry.actorWorkload().ifPresent(plan -> plan.operations().stream().filter(ActorReportContract::admitsIncrementally).forEach(a -> kinds.add(a.getClass().getSimpleName())));
        return kinds;
    }

    /** The kinds of the revision's plan that no passing contract test verified; empty when it is verified. Without evidence every kind is unverified. */
    Set<String> unverifiedKinds(Catalogue.Entry entry) {
        var kinds = new TreeSet<>(kindsOf(entry));
        verifiedKinds.ifPresent(kinds::removeAll);
        return kinds;
    }

    SourceVerification statusOf(Catalogue.Entry entry) {
        if (verifiedKinds.isEmpty()) return SourceVerification.NOT_ASSESSED;
        return unverifiedKinds(entry).isEmpty() ? SourceVerification.VERIFIED : SourceVerification.UNVERIFIED;
    }
}
