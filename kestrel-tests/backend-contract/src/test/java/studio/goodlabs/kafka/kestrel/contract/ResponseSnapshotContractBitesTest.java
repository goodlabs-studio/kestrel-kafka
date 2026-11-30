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
 * Proves the response snapshot contract is not vacuous: a double with exactly one deliberate departure from it, whether of the
 * snapshot or of the patch machinery it rides on (the fault not recorded, not attributed, at the wrong phase, or never spent),
 * fails at least one contract test, and the flawless one fails none. The double runs on a clock the run controls, so a departure
 * that records nothing is detected when the logical deadline of the wait for it passes, by the contract test that is meant to
 * detect it ({@code flaw-expectations/ResponseSnapshotContract.properties}).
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

    private static ContractRunner.Target<ResponseSnapshotContract> contractFor(
            ObservingBackend.SnapshotFlaw snapshotFlaw, ObservingBackend.PatchFlaw patchFlaw, Set<CapabilityId> advertised,
            ManualTimeSource time) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE)
                .withPatchFlaw(patchFlaw)
                .withSnapshotFlaw(snapshotFlaw)
                .withVirtualTime(time)
                .withLogicalObservationDeadlines();
        return new ContractRunner.Target<>(new ResponseSnapshotContract() {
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
            public Optional<CoordinatorRehashContract.CoordinatorView> snapshotCoordinatorView() {
                return Optional.of(backend.coordinatorView());
            }

            @Override
            public Optional<ResponsePatchContract.PatchTraffic> snapshotTraffic() {
                return Optional.of(backend.patchTraffic());
            }
        }, backend);
    }

    private static ContractRunner.Run run(String label, ObservingBackend.SnapshotFlaw snapshotFlaw,
            ObservingBackend.PatchFlaw patchFlaw, Set<CapabilityId> advertised) {
        return ContractRunner.run(label, ResponseSnapshotContract.class,
                time -> contractFor(snapshotFlaw, patchFlaw, advertised, time));
    }

    @Test
    void aFlawlessDoubleFailsNoContractTest() {
        assertThat(run("flawless", ObservingBackend.SnapshotFlaw.NONE, ObservingBackend.PatchFlaw.NONE, advertised())
                .requireDetectedAsExpected().detectedBy()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.SnapshotFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateSnapshotDepartureIsCaught(ObservingBackend.SnapshotFlaw flaw) {
        assertThat(run("snapshot." + flaw, flaw, ObservingBackend.PatchFlaw.NONE, advertised()).requireDetectedAsExpected().detectedBy())
                .as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @ParameterizedTest
    // The last four flaws are those of a field patch, which only ResponsePatchContract reads.
    @EnumSource(value = ObservingBackend.PatchFlaw.class, names = {"NONE", "TOPIC_SELECTOR_MATCHES_EVERY_METADATA_REQUEST",
        "PATCH_CHANGES_THE_CLUSTER", "PERSISTENT_RULE_FIRES_ONCE", "DISARMED_RULE_GOES_ON_PATCHING"},
            mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberatePatchDepartureIsCaughtForCaptureAndReplayToo(ObservingBackend.PatchFlaw flaw) {
        assertThat(run("patch." + flaw, ObservingBackend.SnapshotFlaw.NONE, flaw, advertised()).requireDetectedAsExpected().detectedBy())
                .as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoSnapshotIsAskedForNothing() {
        assertThat(run("not-advertised", ObservingBackend.SnapshotFlaw.NONE, ObservingBackend.PatchFlaw.NONE,
                new HashSet<>(ObservingBackend.ALL_CAPABILITIES)).requireNoInfrastructureFailure().detectedBy()).isEmpty();
    }
}
