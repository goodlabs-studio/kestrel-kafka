// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;

/** Changes logical cluster state directly. Capability: {@code CoreCapabilities.CLUSTER_MUTATION}. */
public interface ClusterMutationPort {

    /**
     * Applies {@code mutation}. Returns after the backend has applied it, so a request that
     * starts afterwards observes the new state.
     *
     * @throws BackendError.CapabilityMissing if the session does not support this mutation
     * @throws BackendError.NotFound if what the mutation names (a topic, a broker, a partition) does not exist
     * @throws BackendError.AlreadyExists if what it would create exists (a topic, a broker id)
     * @throws BackendError.InvalidArgument if the cluster cannot admit it as it is (for example removing the
     *     last broker, or growing a topic by shrinking it)
     * @throws BackendError.Unresolved if the call may have reached the backend and it cannot be said whether the
     *     mutation took effect. Nothing deduplicates a Java mutation, so it is not safe to repeat; the cluster
     *     handle refuses a conflicting mutation on the same boundary until the session ends
     */
    void execute(ClusterMutation mutation);
}
