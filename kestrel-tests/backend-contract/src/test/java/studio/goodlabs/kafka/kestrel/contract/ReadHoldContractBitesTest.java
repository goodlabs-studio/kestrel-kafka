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
 * Proves the read hold contract is not vacuous: a double with exactly one deliberate departure from it fails at least one
 * contract test, and the flawless one fails none. Only the departures a read can show are tried: a read has no effect, so the
 * flaws that apply, undo or discard an effect have nothing to be caught by here (the hold contract's own bites test covers them).
 */
class ReadHoldContractBitesTest {

    private static final int RETENTION = 128;

    private static Set<CapabilityId> advertised() {
        Set<CapabilityId> all = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_READ_HOLDS);
        return all;
    }

    private static ReadHoldContract contractFor(ObservingBackend.HoldFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend = new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withHoldFlaw(flaw).withVirtualTime(new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource());
        return new ReadHoldContract() {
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
            public Optional<ReadHoldTraffic> readHoldTraffic() {
                return Optional.of(backend.readHoldTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.HoldFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        ReadHoldContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : ReadHoldContract.class.getDeclaredMethods()) {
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

    @Test
    void aFlawlessDoubleFailsNoContractTest() throws Exception {
        assertThat(failures(ObservingBackend.HoldFlaw.NONE, advertised())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.HoldFlaw.class,
            names = {"CLIENT_ANSWERED_WHILE_HELD", "RELEASE_RECORDS_AGAIN", "RESPONSE_BEFORE_RESOLUTION", "RESOLUTION_CAUSED_BY_THE_MATCH"})
    void everyDeliberateDepartureThatAReadCanShowIsCaught(ObservingBackend.HoldFlaw flaw) throws Exception {
        assertThat(failures(flaw, advertised())).as("a double that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoReadHoldIsAskedForNothing() throws Exception {
        assertThat(failures(ObservingBackend.HoldFlaw.NONE, new HashSet<>(ObservingBackend.ALL_CAPABILITIES))).isEmpty();
    }
}
