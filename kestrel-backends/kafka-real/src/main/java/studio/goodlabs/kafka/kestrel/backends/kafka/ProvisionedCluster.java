// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.net.InetSocketAddress;

/**
 * A provisioned cluster, owned by the session that asked for it and released by {@link #close()}.
 *
 * <p>The two addresses are the isolation boundary of the evidence: the workload talks to the interposer, which
 * forwards to {@link #clientListener()}; every independent witness, and the backend's own administrative
 * connections, use {@link #witnessBootstrap()} and never the interposer.
 */
public interface ProvisionedCluster extends AutoCloseable {

    /** The broker's client listener, which the interposer forwards to. */
    InetSocketAddress clientListener();

    /** A bootstrap address on a separate named listener whose advertised addresses never lead to the interposer. */
    String witnessBootstrap();

    /** The id of the broker behind {@link #clientListener()}. */
    int brokerId();

    /** The Kafka release as the provisioner knows it ("3.9.0"), or {@code "unknown"}: never a guess. */
    String kafkaRelease();

    /** A description of the cluster's actual profile, so a record names more than the label of an image. */
    String effectiveProfile();

    @Override
    void close();
}
