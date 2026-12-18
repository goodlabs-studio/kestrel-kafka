// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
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
        ScenarioCompatibility compatibility,
        List<ScenarioVariant> variants,
        List<RuntimePremise> premises,
        Optional<String> resolvedFrom) {

    /**
     * A scenario that may have variants and no premises of its own. Premises belong to the one
     * way a scenario runs, so they appear on a scenario only once a variant has been resolved.
     */
    public Scenario(
            String name,
            ClusterSpecification cluster,
            Set<CapabilityRequirement> requirements,
            List<Step> steps,
            List<Assertion> assertions,
            Duration deadline,
            ScenarioCompatibility compatibility,
            List<ScenarioVariant> variants) {
        this(name, cluster, requirements, steps, assertions, deadline, compatibility, variants, List.of(), Optional.empty());
    }

    /** A scenario with a single way to run: no variants. */
    public Scenario(
            String name,
            ClusterSpecification cluster,
            Set<CapabilityRequirement> requirements,
            List<Step> steps,
            List<Assertion> assertions,
            Duration deadline,
            ScenarioCompatibility compatibility) {
        this(name, cluster, requirements, steps, assertions, deadline, compatibility, List.of());
    }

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
        variants = List.copyOf(variants);
        premises = List.copyOf(premises);
        Objects.requireNonNull(resolvedFrom, "resolvedFrom");
        if (resolvedFrom.isPresent() && !variants.isEmpty()) {
            throw new IllegalArgumentException("a scenario resolved from a variant has no variants left");
        }
        if (!variants.isEmpty() && !premises.isEmpty()) {
            throw new IllegalArgumentException("premises belong to a resolved variant, not to a scenario that still has variants");
        }
        if (!variants.isEmpty()) {
            if (!steps.isEmpty()) {
                throw new IllegalArgumentException(
                        "a scenario with variants takes its steps from the selected variant, not shared steps");
            }
            Set<String> names = new HashSet<>();
            for (ScenarioVariant variant : variants) {
                if (!names.add(variant.name())) {
                    throw new IllegalArgumentException("duplicate variant name: " + variant.name());
                }
                // Rejects a variant whose own requirements contradict the shared ones.
                compatibility.requirements().and(variant.applicability());
            }
        }
        if (deadline.isZero() || deadline.isNegative()) {
            throw new IllegalArgumentException("deadline must be positive: " + deadline);
        }
    }

    /** Replace only the cluster specification, retaining all scenario and selection semantics. */
    public Scenario withCluster(ClusterSpecification specification) {
        return new Scenario(name, specification, requirements, steps, assertions, deadline,
                compatibility, variants, premises, resolvedFrom);
    }

    /** The same scenario with these stated capability requirements (the derived ones are not part of them). */
    public Scenario withRequirements(Set<CapabilityRequirement> stated) {
        return new Scenario(name, cluster, stated, steps, assertions, deadline, compatibility, variants, premises, resolvedFrom);
    }

    /** The same scenario with {@code versions} as the protocol versions its typed plan exchanges (see {@link ExactWireVersions}). */
    public Scenario withExactWire(List<studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement.ApiVersions> versions) {
        return new Scenario(name, cluster, requirements, steps, assertions, deadline,
                compatibility.withExactWire(versions), variants, premises, resolvedFrom);
    }

    /**
     * Whether this is the product of {@link #resolve}: the plan of one selected variant, which no
     * longer carries the other variants. It can be run only as part of the scenario it came from,
     * because exact selection (and its ambiguity check) needs every variant.
     */
    public boolean isResolved() {
        return resolvedFrom.isPresent();
    }

    public boolean hasVariants() {
        return !variants.isEmpty();
    }

    /** The shared requirements together with the variant's own: everything that must hold for it to run. */
    public CompatibilityRequirements requirementsOf(ScenarioVariant variant) {
        return compatibility.requirements().and(variant.applicability());
    }

    /**
     * The scenario as it runs once {@code variant} is selected: the variant's steps, the shared
     * assertions, the shared and variant requirements together, and the variant's runtime
     * premises. Everything that decides whether a run is valid travels with the result: nothing
     * the variant needed can be lost by resolving it. Nothing of an unselected
     * variant remains, so what is derived from the result is exactly what will be used.
     */
    public Scenario resolve(ScenarioVariant variant) {
        if (!variants.contains(variant)) {
            throw new IllegalArgumentException("not a variant of " + name + ": " + variant.name());
        }
        return new Scenario(
                name,
                cluster,
                requirements,
                variant.steps(),
                assertions,
                deadline,
                compatibility.withRequirements(requirementsOf(variant)),
                List.of(),
                variant.premises(),
                Optional.of(variant.name()));
    }

    /**
     * What the steps and assertions need, derived from them. Undefined until a variant is
     * selected: steps belong to the variant, so asking earlier would negotiate for steps that may
     * never run. A scenario cannot under-declare
     * this: an injected fault always requires its phase-, API- and action-qualified capability.
     */
    public Set<CapabilityRequirement> derivedRequirements() {
        requireResolved();
        Set<CapabilityRequirement> derived = new LinkedHashSet<>();
        for (Step step : steps) {
            for (CapabilityId id : step.requiredCapabilities()) {
                derived.add(new CapabilityRequirement(id));
            }
        }
        for (Assertion assertion : assertions) {
            derived.addAll(assertion.requires());
        }
        // What the cluster specification itself asks for is the same whoever opens the cluster.
        derived.addAll(cluster.derivedRequirements());
        // Checking a premise reads the observed requests, so it needs observation like any step that does.
        if (!premises.isEmpty()) {
            derived.add(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
            derived.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
        }
        return Set.copyOf(derived);
    }

    private void requireResolved() {
        if (hasVariants()) {
            throw new IllegalStateException("scenario " + name + " has variants; select one with resolve() first");
        }
    }

    /** Everything a backend must provide: the derived requirements plus any stated ones. */
    public Set<CapabilityRequirement> requiredCapabilities() {
        requireResolved();
        Set<CapabilityRequirement> all = new LinkedHashSet<>(requirements);
        all.addAll(derivedRequirements());
        return Set.copyOf(all);
    }
}
