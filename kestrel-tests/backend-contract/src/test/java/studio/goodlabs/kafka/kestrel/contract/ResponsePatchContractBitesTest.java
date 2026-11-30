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
 * Proves the response patch contract is not vacuous: a double with exactly one deliberate departure from it fails at least
 * one contract test, and the flawless one fails none. The double runs on a clock the run controls, so a departure that records
 * nothing is detected when the logical deadline of the wait for it passes (see {@link ContractRunner}), by the contract
 * test that is meant to detect it ({@code flaw-expectations/ResponsePatchContract.properties}).
 */
class ResponsePatchContractBitesTest {

    private static final int RETENTION = 64;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_PATCHES);
        all.addAll(ObservingBackend.PATCH_RULE_SELECTION);
        return all;
    }

    private static ContractRunner.Target<ResponsePatchContract> contractFor(
            ObservingBackend.PatchFlaw flaw, Set<CapabilityId> advertised, ManualTimeSource time) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE)
                .withPatchFlaw(flaw)
                .withVirtualTime(time)
                .withLogicalObservationDeadlines();
        return new ContractRunner.Target<>(new ResponsePatchContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public TimeSource observationTimeSource() {
                return time;
            }

            @Override
            public Optional<PatchTraffic> patchTraffic() {
                return Optional.of(backend.patchTraffic());
            }
        }, backend);
    }

    private static ContractRunner.Run run(ObservingBackend.PatchFlaw flaw, Set<CapabilityId> advertised) {
        return ContractRunner.run("patch." + flaw, ResponsePatchContract.class, time -> contractFor(flaw, advertised, time));
    }

    @Test
    void aFlawlessDoubleFailsNoContractTest() {
        assertThat(run(ObservingBackend.PatchFlaw.NONE, advertised()).requireDetectedAsExpected().detectedBy()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.PatchFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.PatchFlaw flaw) {
        assertThat(run(flaw, advertised()).requireDetectedAsExpected().detectedBy())
                .as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoPatchIsAskedForNothing() {
        assertThat(run(ObservingBackend.PatchFlaw.NONE, new HashSet<>(ObservingBackend.ALL_CAPABILITIES))
                .requireNoInfrastructureFailure().detectedBy()).isEmpty();
    }
}
