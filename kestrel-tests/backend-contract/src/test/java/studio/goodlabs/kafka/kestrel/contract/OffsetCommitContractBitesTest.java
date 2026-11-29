// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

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
 * Proves the OffsetCommit fault contract is not vacuous (#56): a double with exactly one deliberate departure from
 * it fails at least one contract test, and the flawless one fails none. The contract methods are run directly, so a
 * failure here is a real assertion failure of the contract.
 */
class OffsetCommitContractBitesTest {

    private static final int RETENTION = 64;

    private static OffsetCommitFaultContract contractFor(ObservingBackend.CommitFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend =
                new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withCommitFlaw(flaw);
        return new OffsetCommitFaultContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public int observationRetention() {
                return RETENTION;
            }

            @Override
            public Optional<OffsetCommitTraffic> offsetCommitTraffic() {
                return Optional.of(backend.offsetCommitTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.CommitFlaw flaw, Set<CapabilityId> advertised)
            throws IllegalAccessException {
        OffsetCommitFaultContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : OffsetCommitFaultContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.CommitFlaw.NONE, ObservingBackend.ALL_CAPABILITIES)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.CommitFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.CommitFlaw flaw) throws Exception {
        assertThat(failures(flaw, ObservingBackend.ALL_CAPABILITIES))
                .as("a double that %s must fail the contract", flaw)
                .isNotEmpty();
    }
}
