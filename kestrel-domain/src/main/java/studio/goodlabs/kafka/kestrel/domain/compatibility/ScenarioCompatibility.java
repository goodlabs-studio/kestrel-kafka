// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import java.util.Objects;

/**
 * A scenario's Kafka-axis needs: its compatibility requirements, and the declared profile of the
 * workload's client that the client requirements are evaluated against. The client profile lives
 * here until a workload port exists to declare it; it is the workload's claim, not the scenario's.
 */
public record ScenarioCompatibility(CompatibilityRequirements requirements, ClientProfile client) {

    public ScenarioCompatibility {
        Objects.requireNonNull(requirements, "requirements");
        Objects.requireNonNull(client, "client");
    }

    /** No compatibility requirements: the scenario runs on any Kafka. */
    public static ScenarioCompatibility none() {
        return new ScenarioCompatibility(CompatibilityRequirements.none(), ClientProfile.undeclared());
    }

    public boolean isEmpty() {
        return requirements.isEmpty();
    }
}
