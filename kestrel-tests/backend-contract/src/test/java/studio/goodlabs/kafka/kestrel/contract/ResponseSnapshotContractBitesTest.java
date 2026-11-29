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
 * Proves the response snapshot contract is not vacuous: a double with exactly one deliberate departure from it, whether of the
 * snapshot or of the patch machinery it rides on (the fault not recorded, not attributed, at the wrong phase, or never spent),
 * fails at least one contract test, and the flawless one fails none.
 */
class ResponseSnapshotContractBitesTest {

    private static final int RETENTION = 64;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_SNAPSHOTS);
        all.add(new CapabilityId("cluster.mutation.move-leader"));
        all.add(CoordinatorRehashContract.REHASH_COORDINATORS);
        return all;
    }

    private static ResponseSnapshotContract contractFor(
            ObservingBackend.SnapshotFlaw snapshotFlaw, ObservingBackend.PatchFlaw patchFlaw, Set<CapabilityId> advertised) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE)
                .withPatchFlaw(patchFlaw)
                .withSnapshotFlaw(snapshotFlaw);
        return new ResponseSnapshotContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<CoordinatorRehashContract.CoordinatorView> snapshotCoordinatorView() {
                return Optional.of(backend.coordinatorView());
            }

            @Override
            public Optional<ResponsePatchContract.PatchTraffic> snapshotTraffic() {
                return Optional.of(backend.patchTraffic());
            }
        };
    }

    private static List<String> failures(
            ObservingBackend.SnapshotFlaw snapshotFlaw, ObservingBackend.PatchFlaw patchFlaw, Set<CapabilityId> advertised)
            throws IllegalAccessException {
        ResponseSnapshotContract contract = contractFor(snapshotFlaw, patchFlaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : ResponseSnapshotContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.SnapshotFlaw.NONE, ObservingBackend.PatchFlaw.NONE, advertised())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.SnapshotFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateSnapshotDepartureIsCaught(ObservingBackend.SnapshotFlaw flaw) throws Exception {
        assertThat(failures(flaw, ObservingBackend.PatchFlaw.NONE, advertised()))
                .as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @ParameterizedTest
    // The last four flaws are those of a field patch, which only ResponsePatchContract reads.
    @EnumSource(value = ObservingBackend.PatchFlaw.class, names = {"NONE", "TOPIC_SELECTOR_MATCHES_EVERY_METADATA_REQUEST",
        "PATCH_CHANGES_THE_CLUSTER", "PERSISTENT_RULE_FIRES_ONCE", "DISARMED_RULE_GOES_ON_PATCHING"},
            mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberatePatchDepartureIsCaughtForCaptureAndReplayToo(ObservingBackend.PatchFlaw flaw) throws Exception {
        assertThat(failures(ObservingBackend.SnapshotFlaw.NONE, flaw, advertised()))
                .as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoSnapshotIsAskedForNothing() throws Exception {
        assertThat(failures(ObservingBackend.SnapshotFlaw.NONE, ObservingBackend.PatchFlaw.NONE,
                new HashSet<>(ObservingBackend.ALL_CAPABILITIES))).isEmpty();
    }
}
