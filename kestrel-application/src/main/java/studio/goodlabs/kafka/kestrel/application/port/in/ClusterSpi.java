// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import studio.goodlabs.kafka.kestrel.application.port.Spi;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;

/**
 * The explicit SPI of an open cluster ({@code ClusterHandle.spi()}): the backend session's own ports, for a backend author or a
 * test of a backend, never the ordinary path of a consumer. Nothing reached through it is tracked, guarded or released by the
 * handle: a rule armed through {@link #rawFaults()} is invisible to {@code ClusterHandle.faults()}, and the caller disarms it.
 * The handle still owns the session: it is closed by {@code ClusterHandle.close()} and not by the caller.
 */
@Spi
public interface ClusterSpi {

    /**
     * The raw fault port of the session. Rules armed through it are not tracked: the lifecycle's ledger, {@code armed()} and
     * {@code disarmAll()} know only what was armed through {@code ClusterHandle.faults()}.
     *
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.Closed after the handle was closed
     */
    FaultInjectionPort rawFaults();

    /**
     * The backend session behind the handle, as it is. The handle owns it and closes it; its mutation guard, its ledger and its
     * unresolved-effect boundary are bypassed by anything done to the session directly.
     *
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.Closed after the handle was closed
     */
    ClusterSession session();
}
