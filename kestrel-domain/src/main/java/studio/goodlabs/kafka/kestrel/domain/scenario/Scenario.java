package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * A backend-independent description of what must happen and what must hold afterwards.
 * It names Kafka concepts and required capabilities, never a particular simulator's controls.
 */
public record Scenario(
        String name,
        ClusterSpecification cluster,
        Set<CapabilityRequirement> requirements,
        List<Step> steps,
        List<Assertion> assertions,
        Duration deadline) {

    public Scenario {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("scenario name must not be blank");
        }
        Objects.requireNonNull(cluster, "cluster");
        requirements = Set.copyOf(requirements);
        steps = List.copyOf(steps);
        assertions = List.copyOf(assertions);
        Objects.requireNonNull(deadline, "deadline");
        if (deadline.isZero() || deadline.isNegative()) {
            throw new IllegalArgumentException("deadline must be positive: " + deadline);
        }
    }
}
