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
 * Proves the transaction visibility contract is not vacuous (D5b-03, D3-13, D5b-10): a double with exactly one
 * deliberate departure from it fails at least one contract test, and the flawless one fails none.
 */
class TransactionVisibilityContractBitesTest {

    private static final int RETENTION = 128;

    private static TransactionVisibilityContract contractFor(ObservingBackend.TxnFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend =
                new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withTxnFlaw(flaw);
        return new TransactionVisibilityContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<TransactionVisibilityTraffic> transactionVisibilityTraffic() {
                return Optional.of(backend.transactionVisibilityTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.TxnFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        TransactionVisibilityContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : TransactionVisibilityContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.TxnFlaw.NONE, ObservingBackend.ALL_CAPABILITIES)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.TxnFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.TxnFlaw flaw) throws Exception {
        assertThat(failures(flaw, ObservingBackend.ALL_CAPABILITIES))
                .as("a double that %s must fail the contract", flaw)
                .isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoTransactionVisibilityIsAskedForNothing() throws Exception {
        Set<CapabilityId> none = new java.util.HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        none.removeAll(ObservingBackend.ALL_TRANSACTION_VISIBILITY);

        assertThat(failures(ObservingBackend.TxnFlaw.NONE, none)).isEmpty();
    }
}
