// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.Fragment;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import java.util.Optional;

/**
 * Author canonical steps, not a second orchestration engine. Validation uses the runner.
 *
 * <p>The builder only assembles a {@link Scenario}; it does not decide whether it can run. Required capabilities are
 * derived from the steps and assertions, not trusted from {@link #requiring}, and structural validity (for example a
 * scenario with no assertions proves nothing and cannot pass) is judged when the scenario is validated or started, where
 * a problem is reported as an {@code Invalid} outcome; {@link #buildPortable()} already refuses a scenario without
 * assertions. A scenario names no backend: choose that with an
 * {@link ExecutionTarget} at run time.
 *
 * <p>The builder is mutable and not thread-safe. Each {@code build} method returns an immutable value and the builder may be
 * reused; the list-taking methods append, while the single-value methods replace.
 */
public final class ScenarioBuilder {
    private final String name;
    private ClusterSpecification cluster;
    private final List<Step> steps = new ArrayList<>();
    private final List<Assertion> assertions = new ArrayList<>();
    private final List<ScenarioVariant> variants = new ArrayList<>();
    private Duration deadline;
    private Set<CapabilityRequirement> requirements = Set.of();
    private ScenarioCompatibility compatibility = ScenarioCompatibility.none();
    private ScenarioBuilder(String name) { this.name = name; }
    /** A builder for a scenario of this name; the name must not be blank when built. */
    public static ScenarioBuilder named(String name) { return new ScenarioBuilder(name); }
    /** The cluster the scenario needs. Required to build. */
    public ScenarioBuilder cluster(ClusterSpecification value) { cluster = value; return this; }
    /** Appends steps, which run in declaration order on their actor. */
    public ScenarioBuilder steps(Step... value) { steps.addAll(List.of(value)); return this; }
    /** Expand an existing typed fragment through the canonical Fragment contract, before build. */
    public ScenarioBuilder include(Fragment fragment, Map<String, String> arguments) {
        Objects.requireNonNull(fragment, "fragment");
        Objects.requireNonNull(arguments, "arguments");
        steps.addAll(fragment.expand(arguments));
        return this;
    }
    /** Appends the assertions the verdict is decided on. A scenario needs at least one to be runnable. */
    public ScenarioBuilder assertions(Assertion... value) { assertions.addAll(List.of(value)); return this; }
    /**
     * Appends what the statements attached to a plan's operations state ({@link PlanBuilder#operation}, {@link PlanBuilder#assertions}). The statements were
     * compiled beside the plan the scenario declares, so each judges the operation it was written for.
     */
    public ScenarioBuilder assertions(PlanBuilder.Compiled stated) { assertions.addAll(stated.all()); return this; }
    /** The scenario's own deadline: positive, and required to build. Exceeding it is {@code Failed(DEADLINE_EXCEEDED)}, not
     * an infrastructure error. */
    public ScenarioBuilder deadline(Duration value) { deadline = value; return this; }
    /** Replaces the additional capabilities the author states. What the steps and assertions need is derived and added
     * regardless, so a scenario cannot under-declare. */
    public ScenarioBuilder requiring(Set<CapabilityRequirement> value) { requirements = Set.copyOf(value); return this; }
    /** Replaces the Kafka release, API-version, feature and client requirements, evaluated separately from capabilities. */
    public ScenarioBuilder compatibility(ScenarioCompatibility value) { compatibility = value; return this; }
    /** Appends variants. A scenario with variants takes its steps from the selected variant, so it cannot also have
     * shared steps. */
    public ScenarioBuilder variants(ScenarioVariant... value) { variants.addAll(List.of(value)); return this; }
    /** Assembles the scenario. A null cluster or deadline is {@link NullPointerException}; a blank name, a non-positive
     * deadline or the combination of variants and shared steps is {@link IllegalArgumentException}. */
    public Scenario build() { return new Scenario(name, cluster, requirements, steps, assertions, deadline, compatibility, variants); }
    /** A definition for a Java-only native workload that reports {@code reportType}; every native assertion must accept that
     * report type, or {@link IllegalArgumentException}. */
    public <R extends WorkloadObservations> NativeDefinition<R> buildNative(Class<R> reportType) {
        return new NativeDefinition<>(build(), reportType);
    }
    /** A transport-independent definition with no external workload. It carries no target, endpoints or security, and
     * a scenario with no assertions is refused with {@link IllegalArgumentException}. */
    public PortableScenario buildPortable() { return new PortableScenario(build(), new WorkloadContract.None()); }
    /** Author an external workload without the typed actor vocabulary. Uses the existing explicit control lane. */
    public PortableScenario buildExternalPortable() { return new PortableScenario(build(), new WorkloadContract.Untyped()); }
    /** A portable definition that declares a typed actor plan, executed by a managed {@link OperationBinding} or driven by an
     * {@link ExternalRun}. The plan must be concrete: no variants. */
    public PortableScenario buildPortable(ActorWorkload actors) {
        return new PortableScenario(build(), new WorkloadContract.ActorPlan(actors));
    }
}
