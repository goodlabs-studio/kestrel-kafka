// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity;

/**
 * Everything a binding is told to decide whether it can perform a plan (#525, S21; consolidation design 8.2): the operations and the configuration of the actors
 * that perform them (the {@code plan}, whose actions are the requests and hold no expectation), the capabilities the experiment needs of the performer
 * ({@code requirements}, derived by the engine from the definition) and the execution context ({@code security} of the cluster it will meet). It is never the
 * definition: the experiment's scenario, its steps and its assertions, with what it requires of each observation, stay with the engine, which judges what the
 * binding reports.
 *
 * @param plan the operations and actors, as inputs only
 * @param requirements what the experiment needs of whoever performs the operations
 * @param security the security the clusters of the run use (the target's own when it states one, the definition's otherwise)
 */
public record OperationRequest(ActorWorkload plan, List<PerformerRequirement> requirements, ClusterSecurity security) {
    public OperationRequest {
        Objects.requireNonNull(plan);
        requirements = List.copyOf(requirements);
        Objects.requireNonNull(security);
    }

    /** The request the engine derives for a definition that has a typed actor plan, on a cluster with this security. */
    public static OperationRequest of(PortableScenario definition, ClusterSecurity security) {
        return new OperationRequest(definition.actorPlan().orElseThrow(() -> new IllegalArgumentException("a binding performs the operations of a typed actor plan")),
                PerformerRequirement.of(definition), security);
    }

    /** The request for a definition on a cluster with the security its own specification states. */
    public static OperationRequest of(PortableScenario definition) { return of(definition, definition.scenario().cluster().security()); }

    /** Whether the experiment needs a capability of this kind. */
    public boolean requires(Class<? extends PerformerRequirement> kind) { return requirements.stream().anyMatch(kind::isInstance); }

    /** The requirements of this kind, in the order the engine derived them. */
    public <T extends PerformerRequirement> List<T> requirements(Class<T> kind) { return requirements.stream().filter(kind::isInstance).map(kind::cast).toList(); }
}
