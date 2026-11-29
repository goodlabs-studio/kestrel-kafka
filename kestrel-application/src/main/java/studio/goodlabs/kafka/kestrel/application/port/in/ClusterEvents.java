// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.time.Duration;

/**
 * Synchronising with a cluster by position in its trace, not by polling (ADR-0014 amendment P1). A client-side
 * composition of existing contracts: a subscription (ADR-0006) plus a filter plus a bound. It adds no
 * backend-visible semantics.
 *
 * <p>Not implemented here: {@code now()}, the live position fixed when read. The observation port reports no
 * position, so a position can only be a sequence the caller has seen or {@code ReplayPosition.live()}; see
 * ADR-0014 for the open point.
 */
public interface ClusterEvents {

    /**
     * Waits on the caller's thread, within {@code bound}, for the first event at or after {@code query.from()} that
     * matches. An interrupt is cancellation (ADR-0012): the flag is preserved and the call throws
     * {@code BackendError.Cancelled}. A wait started after the handle closed throws {@code BackendError.Closed}.
     *
     * @throws IllegalArgumentException if the bound is not positive
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing if the session
     *     offers no observation
     */
    Awaited await(AwaitQuery query, Duration bound);
}
