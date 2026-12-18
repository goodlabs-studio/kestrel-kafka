// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import studio.goodlabs.kafka.kestrel.application.port.Spi;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;

/**
 * Opens a cluster on the configured backend for a caller that runs its own system under test
 * (ADR-0014). It goes through the same gate as scenario execution: Kafka compatibility, then the
 * capability preflight before anything is provisioned, then the check of the started session.
 */
@Spi
public interface OpenCluster {

    /**
     * Always returns an opening: a failure to open is reported as one of its kinds, not thrown.
     * A request is validated where it is built, so an invalid one never reaches this method.
     */
    ClusterOpening open(ClusterRequest request);
}
