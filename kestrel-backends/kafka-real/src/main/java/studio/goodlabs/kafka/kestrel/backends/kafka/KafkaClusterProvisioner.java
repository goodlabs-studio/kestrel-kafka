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
     * What can be said about the cluster this provisioner would bring up, before it exists: the id of its broker and the Kafka
     * release it runs, as the options state them. Empty when the release is not known without starting it, and then nothing is
     * presented (ADR-0007): a release is never guessed. Starts nothing.
     */
    java.util.Optional<Presentation> presentation(Map<String, String> options);

    /** The broker a cluster will have and its Kafka release, as a major.minor.patch string such as {@code 3.9.0}. */
    record Presentation(int brokerId, String kafkaRelease) {}

    /**
     * Provisions the cluster for one session. The cluster's client listener must advertise
     * {@code request.advertisedClientHost():request.advertisedClientPort()}, the interposer's address, so that a client
     * that bootstrapped through the interposer stays on it after metadata discovery.
     *
     * @throws RuntimeException if the cluster cannot be provisioned; nothing is left running in that case
     */
    ProvisionedCluster provision(ProvisioningRequest request);

    /**
     * What a session asks of a provisioner. {@code advertisedClientHost} and {@code advertisedClientPort} are what clients are told
     * to connect to; {@code listenHost} is the address the interposer binds on the same port, which may differ (a wildcard, say).
     */
    record ProvisioningRequest(String advertisedClientHost, int advertisedClientPort, String listenHost, Map<String, String> options) {
        public ProvisioningRequest {
            options = Map.copyOf(options);
        }

        /** A request whose interposer binds the address it advertises. */
        public ProvisioningRequest(String advertisedClientHost, int advertisedClientPort, Map<String, String> options) {
            this(advertisedClientHost, advertisedClientPort, advertisedClientHost, options);
        }
    }
}
