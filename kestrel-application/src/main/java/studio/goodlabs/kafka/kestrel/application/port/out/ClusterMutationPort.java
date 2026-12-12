// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.application.port.Consumer;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import java.util.Set;

/** Changes logical cluster state directly. Capability: {@code CoreCapabilities.CLUSTER_MUTATION}. */
@Consumer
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

    /**
     * Applies {@code mutation} and returns the effect the backend itself established, not a later read of the cluster and
     * not an independent witness. The per-kind capability {@code cluster.mutation.result.<kind>} is required before any
     * effect; the conflict boundary is the same as {@link #execute}. For add-broker the result carries the identity the
     * acknowledged operation actually allocated, broker zero included; other supported kinds answer
     * {@link ClusterMutationResult.Applied} only once the effect is established. A backend never calls {@link #execute}
     * and then guesses. The default refuses before changing state, so old third-party backends are unaffected.
     *
     * @throws BackendError.CapabilityMissing if the session does not advertise the result capability of this kind
     * @throws BackendError.Unresolved as for {@link #execute}, and also when the backend acknowledged the mutation but
     *     returned no result, or one of another kind: there is no "unknown success" result
     */
    default ClusterMutationResult executeWithResult(ClusterMutation mutation) {
        throw new BackendError.CapabilityMissing(Set.of(new CapabilityId("cluster.mutation.result." + mutation.kind())),
                "result-bearing mutation is not implemented");
    }
}
