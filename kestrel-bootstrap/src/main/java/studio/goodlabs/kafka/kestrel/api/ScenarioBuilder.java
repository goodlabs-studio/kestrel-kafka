// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/** Author canonical steps, not a second orchestration engine. Validation uses the runner. */
public final class ScenarioBuilder {
    private final String name;
    private ClusterSpecification cluster;
    private final List<Step> steps = new ArrayList<>();
    private final List<Assertion> assertions = new ArrayList<>();
    private Duration deadline;
    private Set<CapabilityRequirement> requirements = Set.of();
    private ScenarioCompatibility compatibility = ScenarioCompatibility.none();
    private ScenarioBuilder(String name) { this.name = name; }
    public static ScenarioBuilder named(String name) { return new ScenarioBuilder(name); }
    public ScenarioBuilder cluster(ClusterSpecification value) { cluster = value; return this; }
    public ScenarioBuilder steps(Step... value) { steps.addAll(List.of(value)); return this; }
    public ScenarioBuilder assertions(Assertion... value) { assertions.addAll(List.of(value)); return this; }
    public ScenarioBuilder deadline(Duration value) { deadline = value; return this; }
    public ScenarioBuilder requiring(Set<CapabilityRequirement> value) { requirements = Set.copyOf(value); return this; }
    public ScenarioBuilder compatibility(ScenarioCompatibility value) { compatibility = value; return this; }
    public Scenario build() { return new Scenario(name, cluster, requirements, steps, assertions, deadline, compatibility); }
}
