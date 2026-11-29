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
 * Proves the partial error contract is not vacuous: a double with exactly one deliberate departure fails at least one contract
 * test, and the flawless one fails none. The double answers a Fetch as it answers a request of the administration APIs (a
 * rule on the API, counted per request, retried by the client when the error is one a consumer retries), so it takes the
 * same departures.
 */
class PartialErrorContractBitesTest {

    private static final int RETENTION = 128;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_PARTIAL);
        return all;
    }

    private static PartialErrorContract contractFor(ObservingBackend.PartialFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withPartialFlaw(flaw);
        return new PartialErrorContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<PartialErrorTraffic> partialErrorTraffic() {
                return Optional.of(backend.partialErrorTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.PartialFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        PartialErrorContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : PartialErrorContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.PartialFlaw.NONE, advertised())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.PartialFlaw.class, names = {"FAILS_BOTH_PARTITIONS", "APPLIES_THE_FAILED_PARTITION", "DROPS_THE_OTHER_PARTITION", "FIRES_EVERY_TIME", "RESPONSE_REPORTS_ONE_ENTITY", "RESPONSE_NOT_ATTRIBUTED_TO_THE_FAULT", "WRONG_PHASE", "MATCHES_NO_BATCHED_GROUP"})
    void everyDeliberateDepartureIsCaught(ObservingBackend.PartialFlaw flaw) throws Exception {
        assertThat(failures(flaw, advertised())).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoPartialErrorIsAskedForNothing() throws Exception {
        assertThat(failures(ObservingBackend.PartialFlaw.NONE, new HashSet<>(ObservingBackend.ALL_CAPABILITIES))).isEmpty();
    }
}
