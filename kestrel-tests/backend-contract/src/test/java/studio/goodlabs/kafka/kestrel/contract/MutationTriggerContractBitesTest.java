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
 * Proves the mutation trigger contract is not vacuous: a double with exactly one deliberate departure from it fails at least one
 * contract test, and the flawless one fails none. The double has a leader per partition, which a trigger on a Produce moves. The
 * triggers on the other APIs (Fetch, Heartbeat, AddPartitionsToTxn, TxnOffsetCommit) are proven against the real sidecar only: the
 * double has no model of those requests, and the mechanism the contract asserts is the same for each.
 */
class MutationTriggerContractBitesTest {

    private static final int RETENTION = 64;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_TRIGGERS);
        return all;
    }

    private static ContractRunner.Target<MutationTriggerContract> contractFor(
            ObservingBackend.TriggerFlaw flaw, Set<CapabilityId> advertised, boolean viewReadsTrail, ManualTimeSource time) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE)
                .withTriggerFlaw(flaw)
                .withVirtualTime(time)
                .withLogicalObservationDeadlines();
        if (viewReadsTrail) {
            backend.withRecordedViewReads();
        }
        return new ContractRunner.Target<>(new MutationTriggerContract() {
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
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(backend.lifetimeTraffic());
            }

            @Override
            public Optional<ClusterMutationContract.LeaderView> leaderView() {
                return Optional.of(backend.leaderView());
            }
        }, backend);
    }

    /** The contract methods that detected the departure, which must be the ones meant to ({@link ContractRunner.Run}). */
    private static Set<String> failures(String label, ObservingBackend.TriggerFlaw flaw, Set<CapabilityId> advertised,
            boolean viewReadsTrail) {
        return ContractRunner.run(label, MutationTriggerContract.class, time -> contractFor(flaw, advertised, viewReadsTrail, time))
                .requireDetectedAsExpected().detectedBy();
    }

    @Test
    void aFlawlessDoubleFailsNoContractTest() {
        assertThat(failures("flawless", ObservingBackend.TriggerFlaw.NONE, advertised(), false)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.TriggerFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.TriggerFlaw flaw) {
        assertThat(failures("flaw." + flaw, flaw, advertised(), false)).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    /**
     * The leader a client reads before the rule is armed is a request on the wire, and the response to it can be recorded after
     * the arming (ADR-0006): a subscription from the arming cursor then delivers a response whose request was observed before the
     * cursor. That is a partial window, not an invalid trace (the CI failure of PR #288, evt-16 caused by evt-13).
     */
    @Test
    void aRequestObservedBeforeTheArmingAndConcludedAfterItDoesNotFailAConformingBackend() {
        assertThat(failures("trail.flawless", ObservingBackend.TriggerFlaw.NONE, advertised(), true))
                .as("the response of a view read that trails the arming is legitimate evidence outside the replay window")
                .isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.TriggerFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsStillCaughtWhenAViewReadTrailsTheArming(ObservingBackend.TriggerFlaw flaw) {
        assertThat(failures("trail." + flaw, flaw, advertised(), true)).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoTriggerIsAskedForNothing() {
        assertThat(failures("not-advertised", ObservingBackend.TriggerFlaw.NONE, new HashSet<>(ObservingBackend.ALL_CAPABILITIES), false)).isEmpty();
    }
}
