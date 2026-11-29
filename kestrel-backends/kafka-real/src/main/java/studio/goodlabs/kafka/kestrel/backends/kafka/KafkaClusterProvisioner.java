// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.util.Map;

/**
 * Brings a real Kafka cluster to the state the backend needs: a client listener the interposer forwards to, and a
 * <em>witness</em> listener that is never interposed. It is the backend's own port (ADR-0021): an implementation that
 * starts containers lives in a separate artifact, so the backend itself needs no Docker.
 *
 * <p>Implementations are found with {@link java.util.ServiceLoader}; the {@code external} one is built in.
 */
public interface KafkaClusterProvisioner {

    /** The value of the {@code provisioner} option that selects this implementation. */
    String name();

    /** The other options this implementation reads; an option no implementation reads is refused, never ignored. */
    java.util.Set<String> options();

    /**
     * Provisions the cluster for one session. The cluster's client listener must advertise
     * {@code request.advertisedClientHost():request.advertisedClientPort()}, the interposer's address, so that a client
     * that bootstrapped through the interposer stays on it after metadata discovery.
     *
     * @throws RuntimeException if the cluster cannot be provisioned; nothing is left running in that case
     */
    ProvisionedCluster provision(ProvisioningRequest request);

    /** What a session asks of a provisioner. */
    record ProvisioningRequest(String advertisedClientHost, int advertisedClientPort, Map<String, String> options) {
        public ProvisioningRequest {
            options = Map.copyOf(options);
        }
    }
}
