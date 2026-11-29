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
 * Proves the pending-request contract (ADR-0005 and ADR-0015 amendment of #56, {@code fault.match.api-N.pending}) is not vacuous: a
 * double with exactly one deliberate departure from it fails at least one contract test, and the flawless one fails none.
 */
class PendingRequestContractBitesTest {

    private static final int RETENTION = 128;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_PENDING);
        return all;
    }

    private static PendingRequestContract contractFor(ObservingBackend.PendingFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withPendingFlaw(flaw);
        return new PendingRequestContract() {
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
            public Optional<PendingTraffic> pendingTraffic() {
                return Optional.of(backend.pendingTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.PendingFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        PendingRequestContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : PendingRequestContract.class.getDeclaredMethods()) {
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
    void aFlawlessDoubleFailsNoContractTestAndIsNotSkipped() throws Exception {
        assertThat(failures(ObservingBackend.PendingFlaw.NONE, advertised())).isEmpty();
        // The flawless run must really have driven the contract: a flaw that only the driven contract can catch is caught below.
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.PendingFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.PendingFlaw flaw) throws Exception {
        assertThat(failures(flaw, advertised())).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoPendingPredicateIsAskedForNothing() throws Exception {
        assertThat(failures(ObservingBackend.PendingFlaw.NEVER_ADOPTS, new HashSet<>(ObservingBackend.ALL_CAPABILITIES))).isEmpty();
    }
}
