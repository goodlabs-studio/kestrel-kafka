// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.util.Map;
import java.util.TreeMap;

/**
 * One run of one scenario on one side of a comparison, with what ADR-0009 requires a record to carry. It is plain data:
 * the outcome kinds are those of {@code ScenarioOutcome}, never collapsed to pass or fail.
 *
 * @param observables the externally observable results the scenario's contract names (for example the values readable
 *     from the log), as text, compared by equality only where the comparison asks for them
 */
public record RunRecord(
        Role role,
        Provenance provenance,
        String scenarioId,
        String variant,
        Outcome outcome,
        boolean traceComplete,
        FaultEvidence faultEvidence,
        String mechanism,
        Map<String, String> observables) {

    public enum Role {
        REFERENCE,
        SUBJECT
    }

    public enum Outcome {
        PASSED,
        FAILED,
        UNSUPPORTED,
        INAPPLICABLE,
        INVALID,
        INFRASTRUCTURE_ERROR,
        CANCELLED
    }

    /** Whether the intended fault was shown to have happened at the required stage, on this side. */
    public enum FaultEvidence {
        /** The scenario induces no fault. */
        NOT_REQUIRED,
        ESTABLISHED,
        /** A fault was intended and nothing established it: a client that merely completed does not. */
        NOT_ESTABLISHED
    }

    /**
     * @param backend identity of this side (a backend, or the reference cluster)
     * @param effectiveProfile the profile the run actually had, not only the label of the target
     * @param clientConfig the configuration that selects protocol modes
     */
    public record Provenance(
            String kestrelVersion,
            String backend,
            String backendVersion,
            String kafkaRelease,
            String effectiveProfile,
            String clientLibrary,
            String clientVersion,
            Map<String, String> clientConfig) {

        public Provenance {
            clientConfig = Map.copyOf(clientConfig);
        }

        /** Every field the record needs to be reproduced is present. */
        public boolean complete() {
            return present(kestrelVersion) && present(backend) && present(backendVersion) && present(kafkaRelease)
                    && present(effectiveProfile) && present(clientLibrary) && present(clientVersion) && !clientConfig.isEmpty();
        }

        private static boolean present(String value) {
            return value != null && !value.isBlank();
        }
    }

    public RunRecord {
        observables = Map.copyOf(new TreeMap<>(observables));
    }
}
