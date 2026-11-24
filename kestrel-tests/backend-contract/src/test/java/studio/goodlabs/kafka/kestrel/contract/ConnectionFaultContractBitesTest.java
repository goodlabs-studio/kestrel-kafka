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
        return contractFor(flaw, advertised, java.time.Duration.ZERO);
    }

    /**
     * With a {@code lag} the test thread is late: the traffic sleeps before it looks at a stalled connection (a look is
     * the wait of a third of the bound), the way a loaded host that does not schedule the test thread would (#257).
     */
    private static ConnectionFaultContract contractFor(
            ObservingBackend.ConnectionFlaw flaw, Set<CapabilityId> advertised, java.time.Duration lag) {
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
                return Optional.of(lag.isZero() ? backend.connectionTraffic() : late(backend.connectionTraffic(), lag));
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

    private static final List<String> STALL_TESTS = List.of("stopReadingHoldsTheRequestUntilTheBoundAndKeepsTheConnectionOpen",
            "stallOutputWritesUpToTheBoundaryAndHoldsTheRestUntilTheBound", "stallInputReadsUpToTheBoundaryAndNoFurther",
            "aBlackholeStopsBothDirectionsAtTheirBoundaries");

    private static ConnectionTraffic late(ConnectionTraffic real, java.time.Duration lag) {
        java.time.Duration look = ConnectionFaultContract.STALL_BOUND.dividedBy(3);
        return session -> {
            ConnectionTraffic.Connection connection = real.connect(session);
            return new ConnectionTraffic.Connection() {
                @Override
                public boolean answered() {
                    return connection.answered();
                }

                @Override
                public void send() {
                    connection.send();
                }

                @Override
                public ConnectionTraffic.Reply awaitReply(java.time.Duration wait) {
                    if (wait.equals(look)) {
                        try {
                            Thread.sleep(lag.toMillis());
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                    }
                    return connection.awaitReply(wait);
                }

                @Override
                public int requestBytes() {
                    return connection.requestBytes();
                }

                @Override
                public void close() {
                    connection.close();
                }
            };
        };
    }

    private static List<String> lateFailures(ObservingBackend.ConnectionFlaw flaw) throws IllegalAccessException {
        ConnectionFaultContract contract =
                contractFor(flaw, ObservingBackend.ALL_CAPABILITIES, ConnectionFaultContract.STALL_BOUND.plusMillis(500));
        List<String> outcomes = new ArrayList<>();
        for (Method method : ConnectionFaultContract.class.getDeclaredMethods()) {
            if (!STALL_TESTS.contains(method.getName())) {
                continue;
            }
            try {
                method.invoke(contract);
            } catch (InvocationTargetException e) {
                outcomes.add(method.getName() + ": " + e.getCause().getClass().getSimpleName());
            }
        }
        return outcomes;
    }

    @Test
    void aTestThreadThatResumesPastTheBoundDoesNotFailAHoldThatHeld() throws Exception {
        assertThat(lateFailures(ObservingBackend.ConnectionFlaw.NONE))
                .as("the stall held; the late look is no evidence against it, and no test aborts into a green")
                .isEmpty();
    }

    @Test
    void aTestThreadThatResumesPastTheBoundDoesNotLetAnEarlyReleaseThrough() throws Exception {
        assertThat(lateFailures(ObservingBackend.ConnectionFlaw.STALL_RELEASED_EARLY))
                .as("the bytes arrived before the bound, however late the test looked: every stall test fails, none aborts")
                .hasSize(STALL_TESTS.size())
                .allSatisfy(outcome -> assertThat(outcome).doesNotContain("TestAbortedException"));
    }

    @Test
    void aTestThreadThatResumesPastTheBoundDoesNotLetAnEarlyPartialLeakThrough() throws Exception {
        assertThat(lateFailures(ObservingBackend.ConnectionFlaw.STALL_OUTPUT_LEAKS_EARLY))
                .as("two bytes past the boundary arrived early and the rest on the bound: the first byte beyond the boundary"
                        + " is the evidence, so the late look does not hide the leak, and nothing aborts")
                .anySatisfy(outcome -> assertThat(outcome).startsWith("stallOutputWritesUpToTheBoundaryAndHoldsTheRestUntilTheBound"))
                .allSatisfy(outcome -> assertThat(outcome).doesNotContain("TestAbortedException"));
    }
}
