// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * Proves the frame corruption contract is not vacuous: a double with exactly one deliberate departure from it fails at least
 * one contract test, and the flawless one fails none. The generic patch flaws (the patch ignored, persisting, unrecorded, at
 * the wrong phase, its response unattributed) apply to a corruption as to any patch.
 */
class FrameCorruptionContractBitesTest {

    private static final int RETENTION = 64;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_CORRUPTIONS);
        return all;
    }

    private static FrameCorruptionContract contractFor(
            ObservingBackend.PatchFlaw patchFlaw, ObservingBackend.CorruptionFlaw corruptionFlaw, Set<CapabilityId> advertised) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE)
                .withPatchFlaw(patchFlaw)
                .withCorruptionFlaw(corruptionFlaw);
        return new FrameCorruptionContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<CorruptionTraffic> corruptionTraffic() {
                return Optional.of(backend.corruptionTraffic());
            }
        };
    }

    private static List<String> failures(
            ObservingBackend.PatchFlaw patchFlaw, ObservingBackend.CorruptionFlaw corruptionFlaw, Set<CapabilityId> advertised)
            throws IllegalAccessException {
        FrameCorruptionContract contract = contractFor(patchFlaw, corruptionFlaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : FrameCorruptionContract.class.getDeclaredMethods()) {
            if (!method.isAnnotationPresent(Test.class)) {
                continue;
            }
            try {
                method.invoke(contract);
            } catch (InvocationTargetException e) {
                if (!(e.getCause() instanceof TestAbortedException)) {
                    failed.add(method.getName());
                }
            }
        }
        return failed;
    }

    @Test
    void aFlawlessDoubleFailsNoContractTest() throws Exception {
        assertThat(failures(ObservingBackend.PatchFlaw.NONE, ObservingBackend.CorruptionFlaw.NONE, advertised())).isEmpty();
    }

    @ParameterizedTest
    // The last four flaws are those of a field patch, which only ResponsePatchContract reads.
    @EnumSource(value = ObservingBackend.PatchFlaw.class, names = {"NONE", "TOPIC_SELECTOR_MATCHES_EVERY_METADATA_REQUEST", "PATCH_CHANGES_THE_CLUSTER", "PERSISTENT_RULE_FIRES_ONCE", "DISARMED_RULE_GOES_ON_PATCHING"},
            mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberatePatchDepartureIsCaught(ObservingBackend.PatchFlaw flaw) throws Exception {
        assertThat(failures(flaw, ObservingBackend.CorruptionFlaw.NONE, advertised()))
                .as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.CorruptionFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateCorruptionDepartureIsCaught(ObservingBackend.CorruptionFlaw flaw) throws Exception {
        assertThat(failures(ObservingBackend.PatchFlaw.NONE, flaw, advertised()))
                .as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoCorruptionIsAskedForNothing() throws Exception {
        assertThat(failures(ObservingBackend.PatchFlaw.NONE, ObservingBackend.CorruptionFlaw.NONE,
                new HashSet<>(ObservingBackend.ALL_CAPABILITIES))).isEmpty();
    }
}
