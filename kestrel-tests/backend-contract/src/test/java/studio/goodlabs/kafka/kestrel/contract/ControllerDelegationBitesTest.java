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
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * Proves the delegation contract is not vacuous: a double that departs from it in exactly one way fails the delegation test, and the
 * flawless one fails none.
 */
class ControllerDelegationBitesTest {

    private static ControllerContract contractFor(ObservingBackend.DelegationFlaw flaw, boolean advertised) {
        Set<CapabilityId> ids = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        if (advertised) {
            ids.addAll(ObservingBackend.ALL_CONTROLLER_DELEGATION);
        }
        ObservingBackend backend = new ObservingBackend(ids, 128, ObservingBackend.Flaw.NONE).withDelegationFlaw(flaw);
        return new ControllerContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(backend.traffic());
            }

            @Override
            public java.time.Duration observationTimeout() {
                return java.time.Duration.ofMillis(400);
            }

            @Override
            public Optional<ControllerTraffic> controllerTraffic() {
                return Optional.of(backend.controllerTraffic());
            }
        };
    }

    private static boolean delegationTestFails(ObservingBackend.DelegationFlaw flaw, boolean advertised) throws Exception {
        try {
            contractFor(flaw, advertised).aControllerRequestToAnotherBrokerIsDelegatedAndRecordedOnceCausedByTheClientsRequest();
            return false;
        } catch (TestAbortedException e) {
            return false;
        } catch (AssertionError e) {
            return true;
        }
    }

    @Test
    void aFlawlessDoubleFailsNoDelegationTest() throws Exception {
        assertThat(delegationTestFails(ObservingBackend.DelegationFlaw.NONE, true)).isFalse();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.DelegationFlaw.class, mode = EnumSource.Mode.EXCLUDE, names = "NONE")
    void eachDeliberateFlawIsCaught(ObservingBackend.DelegationFlaw flaw) throws Exception {
        assertThat(delegationTestFails(flaw, true)).as("%s must be caught by the delegation contract", flaw).isTrue();
    }

    @Test
    void aBackendThatAdvertisesNothingSkipsTheDelegationTest() throws Exception {
        assertThat(delegationTestFails(ObservingBackend.DelegationFlaw.NONE, false)).isFalse();
    }
}
