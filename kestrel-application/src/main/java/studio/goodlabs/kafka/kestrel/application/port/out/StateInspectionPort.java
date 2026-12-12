// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.application.port.Consumer;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;

/**
 * Reads externally relevant cluster state as typed witnesses (ADR-0006 section 3, ADR-0012; #62).
 * Capability: {@code CoreCapabilities.STATE_INSPECTION}, plus one capability per witness kind
 * ({@code StateQuery.capability()}) and one per consistency guarantee above unordered.
 *
 * <p>A witness is read on an open session: after the session has closed the port throws
 * {@link BackendError.Closed}. The backend states what it could establish, never what was asked for:
 * the answer's guarantee is at least the one requested or the call is refused.
 */
@Consumer
public interface StateInspectionPort {

    /**
     * @return the witness, whose answer is present, unsupported or unavailable, and whose guarantee
     *     satisfies {@code request.minimum()}
     * @throws BackendError.CapabilityMissing if the session does not advertise the kind of query or the
     *     guarantee asked for: a backend refuses what it cannot substantiate and never returns a weaker witness
     */
    StateSnapshot snapshot(StateRequest request);
}
