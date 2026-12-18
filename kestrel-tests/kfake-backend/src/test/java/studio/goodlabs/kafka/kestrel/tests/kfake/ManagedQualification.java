// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The generated qualification inventory of a managed provider: one dynamic test per registered catalogue revision that declares an actor plan,
 * derived from the catalogue and from the provider's own preflight, never from a list kept here. A revision the provider admits is run end to
 * end and must be Passed on judged evidence; a revision it refuses must be refused at PREFLIGHT as Unsupported with the blocker named, and
 * that refusal is reported as not qualified, never as a pass. Anything else (a bad outcome, a refusal at another stage, an unnamed blocker)
 * fails the inventory.
 */
final class ManagedQualification {
    private ManagedQualification() {}

    /** What the inventory established for one exact revision: qualified by a run, or refused with the blocker named. */
    record Established(Catalogue.Reference reference, Optional<String> blocker) {
        boolean qualified() { return blocker.isEmpty(); }
    }

    /** Every registered revision that declares an actor plan, in catalogue order. */
    static List<Catalogue.Reference> candidates(Kestrel kestrel) {
        return kestrel.catalogue().descriptors().stream()
                .filter(d -> d.workloadForm() == Catalogue.WorkloadForm.ACTOR_PLAN)
                .map(Catalogue.Descriptor::reference).toList();
    }

    /** Establishes one revision or throws AssertionError; a revision neither run-and-Passed nor refused with a blocker is never returned. */
    static Established establish(Kestrel kestrel, Catalogue.Reference reference, ExecutionTarget target, RunPolicy policy, ActorExecutorProvider.Reference provider,
            Duration timeout) throws Exception {
        var entry = kestrel.catalogue().instantiate(reference, Arguments.none());
        var request = ExecutionRequest.of(entry).on(target).policy(policy).managed(provider);
        var preflight = kestrel.scenarios().preflight(request);
        if (preflight.isRefused()) {
            var refusal = preflight.refusalOutcome();
            if (refusal.isEmpty()) {
                throw new AssertionError(label(reference) + " is refused without a terminal outcome (for example an unknown executor)");
            }
            if (!(refusal.get() instanceof ScenarioOutcome.Unsupported unsupported) || unsupported.stage() != UnsupportedStage.PREFLIGHT
                    || unsupported.detail().isBlank()) {
                throw new AssertionError(label(reference) + " is refused, but not at PREFLIGHT as Unsupported with the blocker named: " + refusal.get());
            }
            return new Established(reference, Optional.of(unsupported.detail()));
        }
        try (var run = kestrel.scenarios().start(request)) {
            var result = run.await(timeout);
            if (!(result.scenario().outcome() instanceof ScenarioOutcome.Passed)) {
                throw new AssertionError(label(reference) + " was admitted by the provider but did not pass: " + result.scenario().outcome());
            }
            if (result.judgedEvidence().isEmpty() || result.report().isEmpty()) {
                throw new AssertionError(label(reference) + " passed without judged evidence and a report");
            }
            if (!run.provenance().revision().equals(Optional.of(reference.revision()))
                    || !run.provenance().definitionName().equals(reference.id())) {
                throw new AssertionError(label(reference) + " ran a different revision than the one qualified: " + run.provenance());
            }
        }
        return new Established(reference, Optional.empty());
    }

    /** The generated inventory: a dynamic test for each candidate. What was established is handed to {@code sink}. */
    static Stream<DynamicTest> inventory(Kestrel kestrel, ExecutionTarget target, RunPolicy policy, ActorExecutorProvider.Reference provider, Duration timeout,
            Consumer<Established> sink) {
        return candidates(kestrel).stream().map(reference -> DynamicTest.dynamicTest(label(reference), () -> {
            var established = establish(kestrel, reference, target, policy, provider, timeout);
            sink.accept(established);
            established.blocker().ifPresent(blocker ->
                    System.out.println("managed inventory: " + label(reference) + " NOT QUALIFIED, refused at PREFLIGHT: " + blocker));
        }));
    }

    /**
     * The report row of what was established, in the lane that established it. Its three statuses are separate: the admission and the result
     * come from the provider's preflight and the run, the source status from the executor's contract-test evidence ({@code source}).
     */
    static QualificationReport.Row row(Established e, ActorExecutorProvider.Reference provider, String backend, String lane, QualificationReport.SourceVerification source) {
        var ref = provider.id() + "@" + provider.revision();
        return e.qualified()
                ? new QualificationReport.Row(e.reference().id(), e.reference().revision(), ref, backend, QualificationReport.Admission.ADMITTED, source,
                        QualificationReport.Result.PASSED, "", lane)
                : new QualificationReport.Row(e.reference().id(), e.reference().revision(), ref, backend, QualificationReport.Admission.REFUSED_AT_PREFLIGHT, source,
                        QualificationReport.Result.NOT_QUALIFIED, e.blocker().orElseThrow(), lane);
    }

    /**
     * Writes the generated report where the build asked for it ({@code kestrel.qualification.report}); generated evidence, never committed. The
     * source-verification status of each revision is read from the contract-test evidence the build supplies, from the revision's own plan.
     */
    static void writeReport(Kestrel kestrel, List<Established> established, ActorExecutorProvider.Reference provider, String backend, String lane,
            SourceVerificationEvidence evidence) {
        var target = System.getProperty("kestrel.qualification.report");
        if (target == null || target.isBlank()) return;
        QualificationReport.write(Path.of(target), established.stream()
                .map(e -> row(e, provider, backend, lane, evidence.statusOf(kestrel.catalogue().instantiate(e.reference(), Arguments.none())))).toList());
    }

    static String label(Catalogue.Reference reference) { return reference.id() + "@" + reference.revision(); }
}
