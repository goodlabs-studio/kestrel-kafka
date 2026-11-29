// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;

/**
 * A check on a scenario's result. The kinds are separate because they need different
 * evidence: protocol assertions need only the backend's event trace, application assertions
 * also need observations from a workload adapter, and evidence assertions also read the state
 * witnesses the run took (ADR-0012, amended by #133).
 */
public sealed interface Assertion permits ProtocolAssertion, ApplicationAssertion, EvidenceAssertion {

    String name();

    /**
     * What a backend must provide for this assertion to be decidable. Both kinds need the
     * event trace, so the default is observation; an assertion that also reads cluster state
     * adds {@code CoreCapabilities.STATE_INSPECTION}.
     */
    default Set<CapabilityRequirement> requires() {
        return Set.of(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
    }
}
