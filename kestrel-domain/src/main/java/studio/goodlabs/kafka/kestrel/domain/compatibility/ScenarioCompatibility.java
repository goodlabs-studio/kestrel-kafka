// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import java.util.List;
import java.util.Objects;

/**
 * A scenario's Kafka-axis needs: its compatibility requirements, and the declared profile of the
 * workload's client that the client requirements are evaluated against. The client profile lives
 * here until a workload port exists to declare it; it is the workload's claim, not the scenario's.
 *
 * <p>{@code exactWire} are the API versions the scenario's typed plan itself exchanges on the wire (#525, S20). They are derived from
 * the plan, never authored, and not part of a definition's identity. Each is judged on its own against what the target presents, so
 * two versions of one API (which {@link CompatibilityRequirements} would reject as a contradiction between accepted ranges) are
 * both required, each of its own request.
 */
public record ScenarioCompatibility(
        CompatibilityRequirements requirements,
        ClientProfile client,
        List<CompatibilityRequirement.ApiVersions> exactWire) {

    public ScenarioCompatibility {
        Objects.requireNonNull(requirements, "requirements");
        Objects.requireNonNull(client, "client");
        exactWire = List.copyOf(exactWire);
    }

    /** Authored requirements and a client profile, with no version the plan itself exchanges. */
    public ScenarioCompatibility(CompatibilityRequirements requirements, ClientProfile client) {
        this(requirements, client, List.of());
    }

    /** No compatibility requirements: the scenario runs on any Kafka. */
    public static ScenarioCompatibility none() {
        return new ScenarioCompatibility(CompatibilityRequirements.none(), ClientProfile.undeclared());
    }

    /** The same needs with {@code exactWire} as the versions the plan exchanges (replacing any earlier derivation). */
    public ScenarioCompatibility withExactWire(List<CompatibilityRequirement.ApiVersions> exactWire) {
        return new ScenarioCompatibility(requirements, client, exactWire);
    }

    /** The same needs with other authored requirements. */
    public ScenarioCompatibility withRequirements(CompatibilityRequirements requirements) {
        return new ScenarioCompatibility(requirements, client, exactWire);
    }

    /** Whether the scenario authors no requirement. The versions its plan exchanges are separate: {@link #exactWire}. */
    public boolean isEmpty() {
        return requirements.isEmpty();
    }
}
