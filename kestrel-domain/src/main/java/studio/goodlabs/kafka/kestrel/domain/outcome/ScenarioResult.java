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
