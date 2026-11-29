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
 * Proves the state witness contract is not vacuous (#62): a double with exactly one deliberate departure from it
 * fails at least one contract test, and the flawless one fails none. The contract methods are run directly, so a
 * failure here is a real assertion failure of the contract.
 */
class StateContractBitesTest {

    private static final int RETENTION = 8;

    private static Set<CapabilityId> advertisedFor(ObservingBackend.StateFlaw flaw) {
        Set<CapabilityId> caps = new HashSet<>(ObservingBackend.ALL_OBSERVATION_AND_STATE);
        if (flaw == ObservingBackend.StateFlaw.GUARANTEE_WEAKENED_NOT_REFUSED) {
            caps.remove(StateWitnessContract.AT_LEAST);
        }
        if (flaw == ObservingBackend.StateFlaw.UNADVERTISED_KIND_ANSWERED) {
            caps.remove(StateWitnessContract.LOG);
        }
        return caps;
    }

    private static StateWitnessContract contractFor(ObservingBackend.StateFlaw flaw) {
        ObservingBackend backend = new ObservingBackend(
                        advertisedFor(flaw), RETENTION, ObservingBackend.Flaw.NONE)
                .withStateFlaw(flaw);
        return new StateWitnessContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<StateTraffic> stateTraffic() {
                return Optional.of(backend.stateTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.StateFlaw flaw) throws IllegalAccessException {
        StateWitnessContract contract = contractFor(flaw);
        List<String> failed = new ArrayList<>();
        for (Method method : StateWitnessContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.StateFlaw.NONE)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.StateFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void eachDeliberateFlawIsCaughtByAContractTest(ObservingBackend.StateFlaw flaw) throws Exception {
        assertThat(failures(flaw)).as("contract tests that fail for %s", flaw).isNotEmpty();
    }
}
