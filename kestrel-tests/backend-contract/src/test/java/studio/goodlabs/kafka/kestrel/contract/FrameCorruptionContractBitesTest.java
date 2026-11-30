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
 * Proves the frame corruption contract is not vacuous: a double with exactly one deliberate departure from it fails at least
 * one contract test, and the flawless one fails none. The generic patch flaws (the patch ignored, persisting, unrecorded, at
 * the wrong phase, its response unattributed) apply to a corruption as to any patch. The double runs on a clock the run controls,
 * so a departure that records nothing is detected when the logical deadline of the wait for it passes, by the contract test that
 * is meant to detect it ({@code flaw-expectations/FrameCorruptionContract.properties}).
 */
class FrameCorruptionContractBitesTest {

    private static final int RETENTION = 64;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_CORRUPTIONS);
        return all;
    }

    private static ContractRunner.Target<FrameCorruptionContract> contractFor(
            ObservingBackend.PatchFlaw patchFlaw, ObservingBackend.CorruptionFlaw corruptionFlaw, Set<CapabilityId> advertised,
            ManualTimeSource time) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE)
                .withPatchFlaw(patchFlaw)
                .withCorruptionFlaw(corruptionFlaw)
                .withVirtualTime(time)
                .withLogicalObservationDeadlines();
        return new ContractRunner.Target<>(new FrameCorruptionContract() {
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
            public Optional<CorruptionTraffic> corruptionTraffic() {
                return Optional.of(backend.corruptionTraffic());
            }
        }, backend);
    }

    private static ContractRunner.Run run(String label, ObservingBackend.PatchFlaw patchFlaw,
            ObservingBackend.CorruptionFlaw corruptionFlaw, Set<CapabilityId> advertised) {
        return ContractRunner.run(label, FrameCorruptionContract.class,
                time -> contractFor(patchFlaw, corruptionFlaw, advertised, time));
    }

    @Test
    void aFlawlessDoubleFailsNoContractTest() {
        assertThat(run("flawless", ObservingBackend.PatchFlaw.NONE, ObservingBackend.CorruptionFlaw.NONE, advertised())
                .requireDetectedAsExpected().detectedBy()).isEmpty();
    }

    @ParameterizedTest
    // The last four flaws are those of a field patch, which only ResponsePatchContract reads.
    @EnumSource(value = ObservingBackend.PatchFlaw.class, names = {"NONE", "TOPIC_SELECTOR_MATCHES_EVERY_METADATA_REQUEST", "PATCH_CHANGES_THE_CLUSTER", "PERSISTENT_RULE_FIRES_ONCE", "DISARMED_RULE_GOES_ON_PATCHING"},
            mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberatePatchDepartureIsCaught(ObservingBackend.PatchFlaw flaw) {
        assertThat(run("patch." + flaw, flaw, ObservingBackend.CorruptionFlaw.NONE, advertised()).requireDetectedAsExpected().detectedBy())
                .as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.CorruptionFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateCorruptionDepartureIsCaught(ObservingBackend.CorruptionFlaw flaw) {
        assertThat(run("corruption." + flaw, ObservingBackend.PatchFlaw.NONE, flaw, advertised()).requireDetectedAsExpected().detectedBy())
                .as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoCorruptionIsAskedForNothing() {
        assertThat(run("not-advertised", ObservingBackend.PatchFlaw.NONE, ObservingBackend.CorruptionFlaw.NONE,
                new HashSet<>(ObservingBackend.ALL_CAPABILITIES)).requireNoInfrastructureFailure().detectedBy()).isEmpty();
    }
}
