// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.service.TimeSource;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;

/**
 * Proves the retention contract is not vacuous (ADR-0015 amendment, "retention across a peer close"): a double with exactly one
 * deliberate departure from it fails at least one contract test, and the flawless one fails none. The contract methods are run
 * directly, so a failure here is a real assertion failure of the contract.
 */
class RetainedResponseContractBitesTest {

    private static final int RETENTION = 128;

    private static ContractRunner.Target<RetainedResponseContract> contractFor(
            ObservingBackend.RetentionFlaw flaw, Set<CapabilityId> advertised, ManualTimeSource time) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE)
                .withRetentionFlaw(flaw)
                .withVirtualTime(time)
                .withLogicalObservationDeadlines();
        return new ContractRunner.Target<>(new RetainedResponseContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public java.time.Duration observationTimeout() {
                return java.time.Duration.ofSeconds(3);
            }

            @Override
            public TimeSource observationTimeSource() {
                return time;
            }

            @Override
            public Optional<RetentionTraffic> retentionTraffic() {
                return Optional.of(backend.retentionTraffic());
            }
        }, backend);
    }

    /** The contract methods that detected the departure, which must be the ones meant to ({@link ContractRunner.Run}). */
    private static Set<String> failures(String label, ObservingBackend.RetentionFlaw flaw, Set<CapabilityId> advertised) {
        return ContractRunner.run(label, RetainedResponseContract.class, time -> contractFor(flaw, advertised, time))
                .requireDetectedAsExpected().detectedBy();
    }

    private static Set<CapabilityId> all() {
        return ObservingBackendContractTest.retentionCapabilities();
    }

    @Test
    void aFlawlessDoubleFailsNoContractTest() {
        assertThat(failures("flawless", ObservingBackend.RetentionFlaw.NONE, all())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.RetentionFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.RetentionFlaw flaw) {
        assertThat(failures("flaw." + flaw, flaw, all())).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void theDefaultPolicyIsProvenWithoutRetentionToo() {
        // A backend that advertises no retention is asked for nothing: every test of the contract is skipped.
        Set<CapabilityId> none = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        assertThat(failures("not-advertised", ObservingBackend.RetentionFlaw.NONE, none)).isEmpty();
    }

    @Test
    void aBackendThatAdvertisesARetentionWithoutItsEvidenceIsNotHonest() {
        for (CapabilityId withheld : List.of(
                ObservationCapabilities.RESPONSE_RELEASED_DELIVERY,
                ObservationCapabilities.CONNECTION_CLOSED,
                ObservationCapabilities.CONNECTION_CLOSED_CONNECTION,
                ObservationCapabilities.REQUEST_HOLD_RESOLVED,
                ObservationCapabilities.RESPONSE_WITHHELD,
                new CapabilityId("fault.before-send.withhold.api-0.signal"))) {
            Set<CapabilityId> without = new HashSet<>(all());
            without.remove(withheld);
            assertThat(HonestyCheck.violations(
                            new ObservingBackend(without, RETENTION, ObservingBackend.Flaw.NONE), ObservingBackendContractTest.class))
                    .as("a retention advertised without %s", withheld)
                    .anyMatch(v -> v.contains(withheld.value()) && v.contains("retention across the peer's close"));
        }
    }

    @Test
    void aRetentionAdvertisedWithoutTheContractThatProvesItIsNotHonest() {
        assertThat(ContractRegistry.contractFor(new CapabilityId("fault.before-send.withhold.api-0.survive-peer-close")))
                .contains(RetainedResponseContract.class);
        assertThat(ContractRegistry.contractFor(ObservationCapabilities.RESPONSE_RELEASED_DELIVERY))
                .contains(RetainedResponseContract.class);
        assertThat(HonestyCheck.violations(
                        new ObservingBackend(all(), RETENTION, ObservingBackend.Flaw.NONE), HoldContractBitesTest.class))
                .anyMatch(v -> v.contains("survive-peer-close") && v.contains("does not implement RetainedResponseContract"));
    }
}
