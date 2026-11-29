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

    private static MutationTriggerContract contractFor(ObservingBackend.TriggerFlaw flaw, Set<CapabilityId> advertised) {
        return contractFor(flaw, advertised, false);
    }

    private static MutationTriggerContract contractFor(
            ObservingBackend.TriggerFlaw flaw, Set<CapabilityId> advertised, boolean viewReadsTrail) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withTriggerFlaw(flaw);
        if (viewReadsTrail) {
            backend.withRecordedViewReads();
        }
        return new MutationTriggerContract() {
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
                return Optional.of(backend.lifetimeTraffic());
            }

            @Override
            public Optional<ClusterMutationContract.LeaderView> leaderView() {
                return Optional.of(backend.leaderView());
            }
        };
    }

    private static List<String> failures(ObservingBackend.TriggerFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        return failures(flaw, advertised, false);
    }

    private static List<String> failures(ObservingBackend.TriggerFlaw flaw, Set<CapabilityId> advertised, boolean viewReadsTrail)
            throws IllegalAccessException {
        MutationTriggerContract contract = contractFor(flaw, advertised, viewReadsTrail);
        List<String> failed = new ArrayList<>();
        for (Method method : MutationTriggerContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.TriggerFlaw.NONE, advertised())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.TriggerFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.TriggerFlaw flaw) throws Exception {
        assertThat(failures(flaw, advertised())).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    /**
     * The leader a client reads before the rule is armed is a request on the wire, and the response to it can be recorded after
     * the arming (ADR-0006): a subscription from the arming cursor then delivers a response whose request was observed before the
     * cursor. That is a partial window, not an invalid trace (the CI failure of PR #288, evt-16 caused by evt-13).
     */
    @Test
    void aRequestObservedBeforeTheArmingAndConcludedAfterItDoesNotFailAConformingBackend() throws Exception {
        assertThat(failures(ObservingBackend.TriggerFlaw.NONE, advertised(), true))
                .as("the response of a view read that trails the arming is legitimate evidence outside the replay window")
                .isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.TriggerFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsStillCaughtWhenAViewReadTrailsTheArming(ObservingBackend.TriggerFlaw flaw) throws Exception {
        assertThat(failures(flaw, advertised(), true)).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoTriggerIsAskedForNothing() throws Exception {
        assertThat(failures(ObservingBackend.TriggerFlaw.NONE, new HashSet<>(ObservingBackend.ALL_CAPABILITIES))).isEmpty();
    }
}
