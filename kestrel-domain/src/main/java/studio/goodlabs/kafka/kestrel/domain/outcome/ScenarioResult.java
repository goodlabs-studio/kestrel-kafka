package studio.goodlabs.kafka.kestrel.domain.outcome;

import java.util.Objects;
import java.util.Optional;

/**
 * An outcome with how the scenario was resolved. {@code selection} is present when a variant was
 * selected, whatever the outcome that followed. The outcome alone decides pass or fail.
 */
public record ScenarioResult(ScenarioOutcome outcome, Optional<VariantSelection> selection) {

    public ScenarioResult {
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(selection, "selection");
    }
}
