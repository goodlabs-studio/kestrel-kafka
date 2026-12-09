// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * An outcome with how the scenario was resolved. {@code selection} is present when a variant was
 * selected, whatever the outcome that followed. {@code steps} is what became of each step (D8-16), empty when none ran.
 * {@code evidence} summarises the evidence the run judged (D7-18), present only when the backend completed the trace.
 * The outcome alone decides pass or fail.
 *
 * <p>A result is a value: it is the whole answer of a run, whatever way the run ended. A scenario that was refused
 * before it ran (invalid, unsupported, inapplicable) is a result with that outcome and normally no steps or evidence, not an
 * exception. Never treat the presence of steps or evidence as a pass: only {@link ScenarioOutcome.Passed} is one, and
 * whether any other outcome fails a build is the separate choice of {@link SuitePolicy} and {@link InapplicablePolicy},
 * which never changes the outcome's own status.
 *
 * @param outcome how the run ended
 * @param selection the variant that was selected, if the scenario has variants and one was selected
 * @param steps what became of each step, in declaration order; empty when none ran
 * @param evidence a summary of the evidence judged, only if the backend completed the trace
 */
public record ScenarioResult(
        ScenarioOutcome outcome, Optional<VariantSelection> selection, List<StepResult> steps, Optional<EvidenceSummary> evidence) {

    public ScenarioResult {
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(selection, "selection");
        steps = List.copyOf(steps);
        Objects.requireNonNull(evidence, "evidence");
    }

    /** A result with its steps and no evidence summary. */
    public ScenarioResult(ScenarioOutcome outcome, Optional<VariantSelection> selection, List<StepResult> steps) {
        this(outcome, selection, steps, Optional.empty());
    }

    /** A result that reports no per-step results and no evidence summary: the outcome and the selection only. */
    public ScenarioResult(ScenarioOutcome outcome, Optional<VariantSelection> selection) {
        this(outcome, selection, List.of(), Optional.empty());
    }
}
