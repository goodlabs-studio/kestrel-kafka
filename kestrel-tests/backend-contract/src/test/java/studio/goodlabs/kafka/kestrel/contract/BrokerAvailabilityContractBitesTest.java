// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.service.TimeSource;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * Proves the broker availability contract is not vacuous: a double with exactly one deliberate departure from it fails at
 * least one contract test, and the flawless one fails none.
 */
class BrokerAvailabilityContractBitesTest {

    private static final int RETENTION = 128;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_AVAILABILITY);
        return all;
    }

    private static ContractRunner.Target<BrokerAvailabilityContract> contractFor(
            ObservingBackend.AvailabilityFlaw flaw, Set<CapabilityId> advertised, ManualTimeSource time) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE)
                .withAvailabilityFlaw(flaw)
                .withVirtualTime(time)
                .withLogicalObservationDeadlines();
        return new ContractRunner.Target<>(new BrokerAvailabilityContract() {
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
            public Optional<ConnectionTraffic> connectionTraffic() {
                return Optional.of(backend.connectionTraffic());
            }
        }, backend);
    }

    /** The contract methods that detected the departure, which must be the ones meant to ({@link ContractRunner.Run}). */
    private static java.util.Set<String> failures(String label, ObservingBackend.AvailabilityFlaw flaw, Set<CapabilityId> advertised) {
        return ContractRunner.run(label, BrokerAvailabilityContract.class, time -> contractFor(flaw, advertised, time))
                .requireDetectedAsExpected().detectedBy();
    }

    @Test
    void aFlawlessDoubleFailsNoContractTest() {
        assertThat(failures("flawless", ObservingBackend.AvailabilityFlaw.NONE, advertised())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(
            value = ObservingBackend.AvailabilityFlaw.class,
            names = {"NONE", "UNADVERTISED_CRASH_EXECUTED"},
            mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.AvailabilityFlaw flaw) {
        assertThat(failures("flaw." + flaw, flaw, advertised())).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aCrashExecutedThoughNotAdvertisedIsCaught() {
        Set<CapabilityId> withoutCrash = advertised();
        withoutCrash.remove(BrokerAvailabilityContract.CRASHED);

        assertThat(failures("flawless-without-crash", ObservingBackend.AvailabilityFlaw.NONE, withoutCrash))
                .as("refusing the crash it does not advertise, naming it, is what the honest double does")
                .isEmpty();
        assertThat(failures("flaw.UNADVERTISED_CRASH_EXECUTED", ObservingBackend.AvailabilityFlaw.UNADVERTISED_CRASH_EXECUTED, withoutCrash))
                .as("executing a crash it does not advertise must fail the contract")
                .isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoAvailabilityIsAskedForNothing() {
        Set<CapabilityId> none = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);

        assertThat(failures("flawless-no-availability", ObservingBackend.AvailabilityFlaw.NONE, none)).isEmpty();
    }
}
