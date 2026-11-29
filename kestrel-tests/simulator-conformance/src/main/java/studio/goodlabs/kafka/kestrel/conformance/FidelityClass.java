// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

/**
 * What is known about how a backend's behaviour relates to real Kafka for one scenario (ADR-0009). Execution support
 * is a separate question: a scenario can run on a backend and still be {@link #UNVERIFIED}.
 */
public enum FidelityClass {
    /** No comparable pair of runs has been recorded. The state every claim starts in. */
    UNVERIFIED,
    /** A valid reference and the subject passed, the fault was established where one was required, the invariants agree, and both used the same mechanism. */
    REPRODUCED,
    /** As {@link #REPRODUCED}, but the two sides induced the fault by different mechanisms. The invariants, not the mechanism, are what agrees. */
    SEMANTICALLY_EQUIVALENT,
    /** A valid reference passed and the subject failed, or an invariant it reports differs. A failed verification. */
    DIVERGENT,
    /** The target cannot run the scenario. */
    INAPPLICABLE,
    /** The pair cannot be compared: the reference failed or could not induce the fault, the run is void, provenance or an invariant is missing, or the subject lacks the capability. Never a pass. */
    INCONCLUSIVE;

    /** The spelling used in the catalogue and in result records. */
    public String label() {
        return switch (this) {
            case UNVERIFIED -> "Unverified";
            case REPRODUCED -> "Reproduced";
            case SEMANTICALLY_EQUIVALENT -> "Semantically equivalent";
            case DIVERGENT -> "Divergent";
            case INAPPLICABLE -> "Inapplicable";
            case INCONCLUSIVE -> "Inconclusive";
        };
    }

    public static FidelityClass ofLabel(String label) {
        for (FidelityClass value : values()) {
            if (value.label().equals(label)) {
                return value;
            }
        }
        throw new IllegalArgumentException("not a fidelity classification: " + label);
    }
}
