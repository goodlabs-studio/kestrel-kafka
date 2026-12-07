// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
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
 * Proves the hold contract is not vacuous (#125, #58): a double with exactly one deliberate departure from it fails
 * at least one contract test, and the flawless one fails none. The contract methods are run directly, so a failure
 * here is a real assertion failure of the contract.
 */
class HoldContractBitesTest {

    private static final int RETENTION = 128;

    private static HoldContract contractFor(ObservingBackend.HoldFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend =
                new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withHoldFlaw(flaw).withVirtualTime(new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource());
        return new HoldContract() {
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
            public Optional<HoldTraffic> holdTraffic() {
                return Optional.of(backend.holdTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.HoldFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        HoldContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : HoldContract.class.getDeclaredMethods()) {
            if (!method.isAnnotationPresent(Test.class)) {
                continue;
            }
            try {
                try {
                    method.invoke(contract);
                } finally {
                    // The session is closed whether the contract passed or caught the flaw: nothing it scheduled may outlive it.
                    ((ObservingBackend) contract.createBackend()).assertNoOutstandingVirtualWork();
                }
            } catch (InvocationTargetException e) {
                if (!(e.getCause() instanceof TestAbortedException)) {
                    failed.add(method.getName());
                }
            }
        }
        return failed;
    }

    /** Everything the double does about holds, including the hold that answers with an error on release. */
    private static Set<CapabilityId> withAnswers() {
        Set<CapabilityId> all = new java.util.HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_HOLD_ANSWERS);
        return all;
    }

    @Test
    void aFlawlessDoubleFailsNoContractTest() throws Exception {
        assertThat(failures(ObservingBackend.HoldFlaw.NONE, ObservingBackend.ALL_CAPABILITIES)).isEmpty();
        assertThat(failures(ObservingBackend.HoldFlaw.NONE, withAnswers())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.HoldFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.HoldFlaw flaw) throws Exception {
        assertThat(failures(flaw, withAnswers()))
                .as("a double that %s must fail the contract", flaw)
                .isNotEmpty();
    }

    @Test
    void withheldResponseLossChecksTheCompletedTraceAndIndependentEffect() {
        assertLossDetector(ObservingBackend.HoldFlaw.RESPONSE_AFTER_DISCARD, "a dropped response is never written");
        assertLossDetector(ObservingBackend.HoldFlaw.RELEASE_RECORDS_AGAIN, "exactly one response hold resolution");
        assertLossDetector(ObservingBackend.HoldFlaw.LOSS_UNDOES_THE_EFFECT, "a loss never undoes the effect");
        assertLossDetector(ObservingBackend.HoldFlaw.RESPONSE_LOSS_DRAIN_FAILS, "the observation trace completed without error");
        assertLossDetector(ObservingBackend.HoldFlaw.RESPONSE_HOLD_WITHHOLDS_THE_EFFECT, "the effect is applied before connection loss");
    }

    private static void assertLossDetector(ObservingBackend.HoldFlaw flaw, String assertion) {
        HoldContract contract = contractFor(flaw, withAnswers());
        try {
            assertThatThrownBy(contract::theLossOfTheConnectionOfAWithheldResponseDropsItAndNeverUndoesTheEffect)
                    .isInstanceOf(AssertionError.class).hasMessageContaining(assertion);
        } finally {
            ((ObservingBackend) contract.createBackend()).assertNoOutstandingVirtualWork();
        }
    }

    @Test
    void aBackendThatAdvertisesAHoldWithoutItsEvidenceIsNotProvenByTheContract() throws Exception {
        // The cells without the events that record them, the connection or a witness: the contract refuses to start.
        Set<CapabilityId> cellsOnly = new java.util.HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        cellsOnly.remove(studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities.REQUEST_HOLD_RESOLVED);

        assertThat(failures(ObservingBackend.HoldFlaw.NONE, cellsOnly))
                .as("an advertised request hold without the event that records it fails")
                .isNotEmpty();
        assertThat(HonestyCheck.violations(
                        new ObservingBackend(cellsOnly, RETENTION, ObservingBackend.Flaw.NONE),
                        HoldContractBitesTest.class))
                .anyMatch(v -> v.contains("request-hold-resolved") && v.contains("attributable"));
    }

    @Test
    void aBackendThatAdvertisesNoHoldIsAskedOnlyToRefuseThem() throws Exception {
        Set<CapabilityId> none = new java.util.HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        none.removeAll(ObservingBackend.ALL_HOLDS);

        assertThat(failures(ObservingBackend.HoldFlaw.NONE, none)).isEmpty();
    }
}
