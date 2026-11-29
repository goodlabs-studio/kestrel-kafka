// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;

/** The arming contract is not vacuous: a double that never renews the generation fails it, the flawless one does not. */
class RuleArmingContractBitesTest {

    private static final int RETENTION = 64;

    private static RuleArmingContract contractFor(boolean flawed) {
        Set<CapabilityId> advertised = new HashSet<>(ObservingBackend.ALL_OBSERVATION);
        advertised.add(ObservationCapabilities.RULE_ARMING);
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE);
        if (flawed) {
            backend.withArmingNotRenewed();
        }
        return new RuleArmingContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(backend.traffic());
            }

            @Override
            public Duration observationTimeout() {
                return Duration.ofSeconds(3);
            }
        };
    }

    @Test
    void aBackendThatStampsEveryArmingWithItsOwnGenerationPasses() {
        contractFor(false).everyRuleBoundEventCarriesTheGenerationOfTheArmingItBelongsTo();
    }

    @Test
    void aBackendThatNeverRenewsTheGenerationFails() {
        assertThatThrownBy(() -> contractFor(true)
                        .everyRuleBoundEventCarriesTheGenerationOfTheArmingItBelongsTo())
                .isInstanceOf(AssertionError.class);
    }
}
