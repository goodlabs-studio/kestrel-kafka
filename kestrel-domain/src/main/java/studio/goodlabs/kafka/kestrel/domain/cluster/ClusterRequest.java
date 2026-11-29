// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/**
 * What a caller that wants a cluster directly needs from it (ADR-0014): the cluster, the
 * capabilities it declares it will use, and its Kafka-compatibility requirements with the declared
 * profile of its client. The capabilities {@link ClusterSpecification#derivedRequirements()} are
 * added by whoever opens the cluster, so a request cannot under-declare them.
 *
 * <p>Declaring a requirement is what makes an absence visible before anything is provisioned; it
 * does not restrict the cluster that is opened.
 */
public record ClusterRequest(
        ClusterSpecification cluster, Set<CapabilityRequirement> requirements, ScenarioCompatibility compatibility) {

    public ClusterRequest {
        Objects.requireNonNull(cluster, "cluster");
        requirements = Set.copyOf(requirements);
        Objects.requireNonNull(compatibility, "compatibility");
    }

    /** A cluster with nothing declared beyond what its specification derives, on any Kafka. */
    public static ClusterRequest of(ClusterSpecification cluster) {
        return new ClusterRequest(cluster, Set.of(), ScenarioCompatibility.none());
    }

    public ClusterRequest requiring(CapabilityId... ids) {
        Set<CapabilityRequirement> all = new LinkedHashSet<>(requirements);
        for (CapabilityId id : ids) {
            all.add(new CapabilityRequirement(id));
        }
        return new ClusterRequest(cluster, all, compatibility);
    }

    public ClusterRequest withCompatibility(ScenarioCompatibility compatibility) {
        return new ClusterRequest(cluster, requirements, compatibility);
    }
}
