package studio.goodlabs.kafka.kestrel.domain.outcome;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * An outcome with how the scenario was resolved. {@code selection} is present when a variant was
 * selected, whatever the outcome that followed. {@code steps} is what became of each step (D8-16), empty when none ran.
 * The outcome alone decides pass or fail.
 */
public record ScenarioResult(ScenarioOutcome outcome, Optional<VariantSelection> selection, List<StepResult> steps) {

    public ScenarioResult {
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(selection, "selection");
        steps = List.copyOf(steps);
    }

    /** A result that reports no per-step results: the outcome and the selection only. */
    public ScenarioResult(ScenarioOutcome outcome, Optional<VariantSelection> selection) {
        this(outcome, selection, List.of());
    }
}
