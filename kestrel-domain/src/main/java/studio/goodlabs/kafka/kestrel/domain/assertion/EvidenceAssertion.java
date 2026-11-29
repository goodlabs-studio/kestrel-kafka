// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

/**
 * An assertion over the evidence of a run: the complete trace, what the workload reported and the state
 * witnesses the run took while its session was open (ADR-0012 as amended by #133, ADR-0006 section 3).
 *
 * <p>It declares the witnesses it reads ({@link #witnesses()}), and the runner refuses to evaluate it,
 * before it can pass, when one is missing ({@code Invalid}: no step took it), was answered
 * {@code unsupported} ({@code Invalid}: the scenario cannot be verified as described), was answered
 * {@code unavailable} ({@code InfrastructureError}), is of another kind, or gives a weaker ordering than the
 * assertion needs ({@code Invalid}). Evidence that is not there is never read as evidence that nothing
 * happened.
 */
public non-sealed interface EvidenceAssertion extends Assertion {

    /** The witnesses this assertion reads, by the name of the step that takes each. */
    List<WitnessRequirement> witnesses();

    /** Whether the assertion reads what the workload reported, which needs a workload. */
    default boolean requiresWorkload() {
        return false;
    }

    /**
     * Decides on the evidence. A check that cannot be made on what is there throws
     * {@link AssertionEvidenceException}; it never returns a pass for it.
     */
    AssertionResult evaluate(Evidence evidence);

    /** Observation, state inspection and each witness kind (and the ordering it needs) the assertion reads. */
    @Override
    default Set<CapabilityRequirement> requires() {
        Set<CapabilityRequirement> required = new LinkedHashSet<>();
        required.add(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
        if (!witnesses().isEmpty()) {
            required.add(new CapabilityRequirement(CoreCapabilities.STATE_INSPECTION));
        }
        for (WitnessRequirement witness : witnesses()) {
            for (CapabilityId id : witness.requiredCapabilities()) {
                required.add(new CapabilityRequirement(id));
            }
        }
        return Set.copyOf(required);
    }

    /** What an assertion needs of one witness. */
    record WitnessRequirement(String name, String kind, ConsistencyGuarantee minimum) {
        public WitnessRequirement {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(minimum, "minimum");
        }

        /** A witness of {@code kind} with no ordering against the trace. */
        public static WitnessRequirement unordered(String name, String kind) {
            return new WitnessRequirement(name, kind, ConsistencyGuarantee.UNORDERED);
        }

        Set<CapabilityId> requiredCapabilities() {
            Set<CapabilityId> ids = new LinkedHashSet<>();
            ids.add(StateQuery.capabilityOf(kind));
            if (minimum.capability() != null) {
                ids.add(minimum.capability());
            }
            return ids;
        }
    }
}
