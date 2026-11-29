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
 * Proves the topic limit contract is not vacuous: a double with exactly one deliberate departure from it fails at least one
 * contract test, and the flawless one fails none.
 */
class TopicLimitContractBitesTest {

    private static final int RETENTION = 64;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_LIMITS);
        return all;
    }

    private static TopicLimitContract contractFor(ObservingBackend.LimitFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withLimitFlaw(flaw);
        return new TopicLimitContract() {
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
                return Optional.of(backend.limitTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.LimitFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        TopicLimitContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : TopicLimitContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.LimitFlaw.NONE, advertised())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.LimitFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.LimitFlaw flaw) throws Exception {
        assertThat(failures(flaw, advertised())).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatEnforcesNoLimitIsAskedForNothing() throws Exception {
        assertThat(failures(ObservingBackend.LimitFlaw.NONE, new HashSet<>(ObservingBackend.ALL_CAPABILITIES))).isEmpty();
    }
}
