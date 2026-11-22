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
 * Proves the connection fault contract is not vacuous (D2-01): a double with exactly one deliberate departure from it
 * fails at least one contract test, and the flawless one fails none.
 */
class ConnectionFaultContractBitesTest {

    private static final int RETENTION = 128;

    private static ConnectionFaultContract contractFor(ObservingBackend.ConnectionFlaw flaw, Set<CapabilityId> advertised) {
        ObservingBackend backend =
                new ObservingBackend(advertised, RETENTION, ObservingBackend.Flaw.NONE).withConnectionFlaw(flaw);
        return new ConnectionFaultContract() {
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
            public Optional<ConnectionTraffic> connectionTraffic() {
                return Optional.of(backend.connectionTraffic());
            }
        };
    }

    private static List<String> failures(ObservingBackend.ConnectionFlaw flaw, Set<CapabilityId> advertised) throws IllegalAccessException {
        ConnectionFaultContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : ConnectionFaultContract.class.getDeclaredMethods()) {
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
        assertThat(failures(ObservingBackend.ConnectionFlaw.NONE, ObservingBackend.ALL_CAPABILITIES)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = ObservingBackend.ConnectionFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(ObservingBackend.ConnectionFlaw flaw) throws Exception {
        assertThat(failures(flaw, ObservingBackend.ALL_CAPABILITIES))
                .as("a double that %s must fail the contract", flaw)
                .isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesARefusalWithoutItsEvidenceIsNotProvenByTheContract() throws Exception {
        Set<CapabilityId> withoutTheClose = new java.util.HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        withoutTheClose.remove(studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities.CONNECTION_CLOSED);

        assertThat(failures(ObservingBackend.ConnectionFlaw.NONE, withoutTheClose))
                .as("an advertised refusal without the event that records it fails")
                .isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoConnectionFaultIsAskedForNothing() throws Exception {
        Set<CapabilityId> none = new java.util.HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        none.removeAll(ObservingBackend.ALL_CONNECTION_FAULTS);

        assertThat(failures(ObservingBackend.ConnectionFlaw.NONE, none)).isEmpty();
    }
}
