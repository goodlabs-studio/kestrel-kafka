package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * A backend-independent description of what must happen and what must hold afterwards.
 * It names Kafka concepts and required capabilities, never a particular simulator's controls.
 *
 * <p>{@code requirements} holds <em>additional</em> capabilities the author states, such as
 * one tied to the cluster configuration. What the steps and assertions need is derived from
 * them, not trusted from this set: see {@link #requiredCapabilities()}.
 *
 * <p>{@code compatibility} is the separate Kafka axis (ADR-0007): what the scenario needs from
 * the Kafka release, API versions, features and client, evaluated before and independently of
 * capabilities.
 */
public record Scenario(
        String name,
        ClusterSpecification cluster,
        Set<CapabilityRequirement> requirements,
        List<Step> steps,
        List<Assertion> assertions,
        Duration deadline,
        ScenarioCompatibility compatibility) {

    /** A scenario with no compatibility requirements. */
    public Scenario(
            String name,
            ClusterSpecification cluster,
            Set<CapabilityRequirement> requirements,
            List<Step> steps,
            List<Assertion> assertions,
            Duration deadline) {
        this(name, cluster, requirements, steps, assertions, deadline, ScenarioCompatibility.none());
    }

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
        Objects.requireNonNull(compatibility, "compatibility");
        if (deadline.isZero() || deadline.isNegative()) {
            throw new IllegalArgumentException("deadline must be positive: " + deadline);
        }
    }

    /**
     * What the steps and assertions need, derived from them. A scenario cannot under-declare
     * this: an injected fault always requires its phase-, API- and action-qualified capability.
     */
    public Set<CapabilityRequirement> derivedRequirements() {
        Set<CapabilityRequirement> derived = new LinkedHashSet<>();
        for (Step step : steps) {
            for (CapabilityId id : step.requiredCapabilities()) {
                derived.add(new CapabilityRequirement(id));
            }
        }
        for (Assertion assertion : assertions) {
            derived.addAll(assertion.requires());
        }
        return Set.copyOf(derived);
    }

    /** Everything a backend must provide: the derived requirements plus any stated ones. */
    public Set<CapabilityRequirement> requiredCapabilities() {
        Set<CapabilityRequirement> all = new LinkedHashSet<>(requirements);
        all.addAll(derivedRequirements());
        return Set.copyOf(all);
    }
}
