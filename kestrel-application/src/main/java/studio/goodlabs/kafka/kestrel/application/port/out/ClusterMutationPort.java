package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;

/** Changes logical cluster state directly. Capability: {@code CoreCapabilities.CLUSTER_MUTATION}. */
public interface ClusterMutationPort {

    /**
     * Applies {@code mutation}. Returns after the backend has applied it, so a request that
     * starts afterwards observes the new state.
     *
     * @throws BackendError.CapabilityMissing if the session does not support this mutation
     */
    void execute(ClusterMutation mutation);
}
