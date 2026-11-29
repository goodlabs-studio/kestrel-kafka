// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import java.util.List;
import java.util.Objects;

/**
 * What differs between the ways one semantic scenario runs: when it applies (compatibility
 * requirements on the Kafka release, features, client mode or API versions), the steps that drive
 * that protocol, and the runtime premises those steps assume. What is shared (intent, cluster
 * needs, and the assertions that make up the recovery contract) stays on the {@link Scenario}.
 */
public record ScenarioVariant(
        String name, CompatibilityRequirements applicability, List<Step> steps, List<RuntimePremise> premises) {

    public ScenarioVariant {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("variant name must not be blank");
        }
        Objects.requireNonNull(applicability, "applicability");
        steps = List.copyOf(steps);
        premises = List.copyOf(premises);
    }

    public ScenarioVariant(String name, CompatibilityRequirements applicability, List<Step> steps) {
        this(name, applicability, steps, List.of());
    }
}
