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
 * Proves the Fetch fault contract is not vacuous: a double with exactly one deliberate departure fails at least one contract
 * test, and the flawless one fails none. The double answers a Fetch as it answers a request of the administration APIs (a
 * rule on the API, counted per request, retried by the client when the error is one a consumer retries), so it takes the
 * same departures.
 */
class FetchFaultContractBitesTest {

    private static final int RETENTION = 128;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_FETCH);
        return all;
    }

    private static FetchFaultContract contractFor(ObservingBackend.AdminFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withAdminFlaw(flaw);
        return new FetchFaultContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<FetchTraffic> fetchTraffic() {
                return Optional.of(backend.fetchTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.AdminFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        FetchFaultContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : FetchFaultContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.AdminFlaw.NONE, advertised())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.AdminFlaw.class, names = {"IGNORES_THE_RULE", "FIRES_EVERY_TIME", "WRONG_PHASE", "IGNORES_THE_OCCURRENCE"})
    void everyDeliberateDepartureIsCaught(ObservingBackend.AdminFlaw flaw) throws Exception {
        assertThat(failures(flaw, advertised())).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoFetchFaultIsAskedForNothing() throws Exception {
        assertThat(failures(ObservingBackend.AdminFlaw.NONE, new HashSet<>(ObservingBackend.ALL_CAPABILITIES))).isEmpty();
    }
}
