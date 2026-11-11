package studio.goodlabs.kafka.kestrel.application.port.in;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;

/** Returns a running session's cluster to its initial state so it can be reused. Not implemented yet. */
public interface ResetCluster {

    void reset(ClusterSessionId session);
}
