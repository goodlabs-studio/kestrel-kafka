// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;

/** Where a definition executes, never part of the definition itself. */
public record ExecutionTarget(String backend, Map<String, String> options, Optional<BrokerEndpoints> endpoints,
        Optional<ClusterSecurity> security) {
    public ExecutionTarget {
        if (Objects.requireNonNull(backend).isBlank()) throw new IllegalArgumentException("backend required");
        options = Map.copyOf(options);
        Objects.requireNonNull(endpoints);
        Objects.requireNonNull(security);
    }
    public ExecutionTarget(String backend, Map<String, String> options) { this(backend, options, Optional.empty(), Optional.empty()); }
    public static ExecutionTarget of(String backend) { return new ExecutionTarget(backend, Map.of()); }
    ClusterSpecification bind(ClusterSpecification spec) {
        var bound = endpoints.map(spec::withEndpoints).orElse(spec);
        return security.map(bound::withSecurity).orElse(bound);
    }
    /** Target options may contain secrets; do not include their values in diagnostics. */
    @Override public String toString() { return "ExecutionTarget[backend=" + backend + "]"; }
}
