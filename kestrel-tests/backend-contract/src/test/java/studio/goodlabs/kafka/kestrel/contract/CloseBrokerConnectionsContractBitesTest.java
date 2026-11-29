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
 * Proves the close-broker-connections contract is not vacuous: a double with exactly one deliberate departure from it fails
 * at least one contract test, and the flawless one fails none.
 */
class CloseBrokerConnectionsContractBitesTest {

    private static final int RETENTION = 128;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_AVAILABILITY);
        all.addAll(ObservingBackend.ALL_CLOSE_CONNECTIONS);
        return all;
    }

    private static CloseBrokerConnectionsContract contractFor(ObservingBackend.CloseFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withCloseFlaw(flaw);
        return new CloseBrokerConnectionsContract() {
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
            public Optional<ConnectionTraffic> closeConnectionsTraffic() {
                return Optional.of(backend.connectionTraffic());
            }

            @Override
            public Optional<BrokerLifecycleContract.MembershipView> closeConnectionsMembershipView() {
                return Optional.of(backend.membershipView());
            }
        };
    }

    private static List<String> failures(ObservingBackend.CloseFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        CloseBrokerConnectionsContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : CloseBrokerConnectionsContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.CloseFlaw.NONE, advertised())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(
            value = ObservingBackend.CloseFlaw.class,
            names = {"NONE", "UNADVERTISED_EXECUTED"},
            mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.CloseFlaw flaw) throws Exception {
        assertThat(failures(flaw, advertised())).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aCloseExecutedThoughNotAdvertisedIsCaught() throws Exception {
        Set<CapabilityId> without = advertised();
        without.remove(CloseBrokerConnectionsContract.CLOSE_CONNECTIONS);

        assertThat(failures(ObservingBackend.CloseFlaw.NONE, without))
                .as("refusing the mutation it does not advertise, naming it, is what the honest double does")
                .isEmpty();
        assertThat(failures(ObservingBackend.CloseFlaw.UNADVERTISED_EXECUTED, without))
                .as("executing a mutation it does not advertise must fail the contract")
                .isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNothingToCloseIsAskedForNothing() throws Exception {
        Set<CapabilityId> none = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);

        assertThat(failures(ObservingBackend.CloseFlaw.NONE, none)).isEmpty();
    }
}
