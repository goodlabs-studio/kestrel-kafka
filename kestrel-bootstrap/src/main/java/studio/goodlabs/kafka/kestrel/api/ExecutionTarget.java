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

/**
 * Where a definition executes, never part of the definition itself: the same immutable definition can be unsupported on
 * one target and run on another, so support is negotiated against the target at run time, not stored in the definition.
 *
 * <p>{@code backend} names a backend registered with the facade's registry, and {@code options} are that backend's
 * settings (for example an address to attach to). Options may carry secrets: they are copied defensively, and neither
 * {@link #toString()} nor a run's provenance includes their values. When {@code endpoints} or {@code security} are
 * present they replace the cluster specification's own when the definition is bound for a run or an opening; a portable
 * definition itself never carries either.
 *
 * @param backend the registered backend name; not blank
 * @param options backend-specific settings, possibly secret
 * @param endpoints broker endpoints to use instead of the definition's, if any
 * @param security cluster security to use instead of the definition's, if any
 */
public record ExecutionTarget(String backend, Map<String, String> options, Optional<BrokerEndpoints> endpoints,
        Optional<ClusterSecurity> security) {
    public ExecutionTarget {
        if (Objects.requireNonNull(backend).isBlank()) throw new IllegalArgumentException("backend required");
        options = Map.copyOf(options);
        Objects.requireNonNull(endpoints);
        Objects.requireNonNull(security);
    }
    /** A target with the backend's own endpoints and security. */
    public ExecutionTarget(String backend, Map<String, String> options) { this(backend, options, Optional.empty(), Optional.empty()); }
    /** A target for the named backend with no options. */
    public static ExecutionTarget of(String backend) { return new ExecutionTarget(backend, Map.of()); }
    ClusterSpecification bind(ClusterSpecification spec) {
        var bound = endpoints.map(spec::withEndpoints).orElse(spec);
        return security.map(bound::withSecurity).orElse(bound);
    }
    /** Target options may contain secrets; do not include their values in diagnostics. */
    @Override public String toString() { return "ExecutionTarget[backend=" + backend + "]"; }
}
