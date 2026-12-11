// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;

/**
 * Proves the controller contract is not vacuous: a simulated cluster that departs from it in exactly one way fails at least one
 * contract test, and the flawless one fails none. The simulation keeps a controller and a set of brokers per session.
 */
class ControllerContractBitesTest {

    enum Flaw {
        NONE,
        IGNORES_THE_CHANGE,
        ONLY_BROKER_ZERO_REPORTS_IT,
        THE_FORMER_CONTROLLER_STILL_SERVES,
        THE_NEW_CONTROLLER_REFUSES,
        AN_UNKNOWN_BROKER_IS_ACCEPTED,
        THE_REMOVED_CONTROLLER_IS_STILL_THE_CONTROLLER,
        THE_FORMER_CONTROLLER_CANNOT_BE_REMOVED,
        A_REFUSED_CHANGE_STILL_MOVES_THE_CONTROLLER
    }

    private static final Set<CapabilityId> ADVERTISED = new HashSet<>();

    static {
        ADVERTISED.addAll(ObservingBackend.ALL_CAPABILITIES);
        ADVERTISED.add(ControllerContract.SET_CONTROLLER);
        ADVERTISED.add(BrokerLifecycleContract.REMOVE_BROKER);
    }

    private static final class Cluster {
        volatile int controller = 2; // the last of three, as a cluster picks it at start
        volatile int reportedByZero = 2;
        final Set<Integer> brokers = new HashSet<>(Set.of(0, 1, 2));
    }

    private static ControllerContract contractFor(Flaw flaw, boolean advertised) {
        Set<CapabilityId> ids = new HashSet<>(advertised ? ADVERTISED : ObservingBackend.ALL_CAPABILITIES);
        ObservingBackend inner = new ObservingBackend(ids, 128, ObservingBackend.Flaw.NONE);
        Map<String, Cluster> clusters = new ConcurrentHashMap<>();
        ClusterBackend backend = new ClusterBackend() {
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }

            @Override
            public BackendCapabilities capabilities() {
                return inner.capabilities();
            }

            @Override
            public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
                return inner.preflight(spec, required);
            }

            @Override
            public ClusterSession start(ClusterSpecification spec) {
                ClusterSession session = inner.start(spec);
                Cluster cluster = new Cluster();
                clusters.put(session.id().value(), cluster);
                return (ClusterSession) Proxy.newProxyInstance(
                        ClusterSession.class.getClassLoader(), new Class<?>[] {ClusterSession.class}, (proxy, method, args) -> {
                            try {
                                if (method.getName().equals("mutations") && method.getParameterCount() == 0) {
                                    ClusterMutationPort delegate = session.mutations();
                                    return (ClusterMutationPort) mutation -> {
                                        if (mutation instanceof ClusterMutation.SetController set) {
                                            setController(flaw, cluster, set.broker().value());
                                        } else if (mutation instanceof ClusterMutation.RemoveBroker remove) {
                                            removeBroker(flaw, cluster, remove.brokerId().value());
                                        } else {
                                            delegate.execute(mutation);
                                        }
                                    };
                                }
                                return method.invoke(session, args);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
            }
        };
        return new ControllerContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(inner.traffic());
            }

            @Override
            public java.time.Duration observationTimeout() {
                return java.time.Duration.ofMillis(400);
            }

            @Override
            public Optional<ControllerTraffic> controllerTraffic() {
                return Optional.of(new Traffic(flaw, clusters));
            }
        };
    }

    private static void setController(Flaw flaw, Cluster cluster, int broker) {
        if (!cluster.brokers.contains(broker) && flaw != Flaw.AN_UNKNOWN_BROKER_IS_ACCEPTED) {
            if (flaw == Flaw.A_REFUSED_CHANGE_STILL_MOVES_THE_CONTROLLER) {
                cluster.controller = broker;
                cluster.reportedByZero = broker;
            }
            throw new BackendError.NotFound("no broker " + broker);
        }
        if (flaw == Flaw.IGNORES_THE_CHANGE) {
            return;
        }
        cluster.controller = broker;
        cluster.reportedByZero = broker;
    }

    private static void removeBroker(Flaw flaw, Cluster cluster, int broker) {
        if (broker != cluster.controller && flaw == Flaw.THE_FORMER_CONTROLLER_CANNOT_BE_REMOVED) {
            throw new BackendError.InvalidArgument("broker " + broker + " cannot be removed");
        }
        cluster.brokers.remove(broker);
        if (broker == cluster.controller && flaw != Flaw.THE_REMOVED_CONTROLLER_IS_STILL_THE_CONTROLLER) {
            // the removal of the controller selects the lowest surviving broker
            cluster.controller = cluster.brokers.stream().min(Integer::compare).orElseThrow();
            cluster.reportedByZero = cluster.controller;
        }
    }

    private record Traffic(Flaw flaw, Map<String, Cluster> clusters) implements ControllerContract.ControllerTraffic {

        private Cluster of(ClusterSession session) {
            return clusters.get(session.id().value());
        }

        @Override
        public int controllerReportedBy(ClusterSession session, int broker) {
            Cluster c = of(session);
            return flaw == Flaw.ONLY_BROKER_ZERO_REPORTS_IT && broker != 0 ? 2 : c.controller;
        }

        @Override
        public int createTopicError(ClusterSession session, int broker, String topic) {
            Cluster c = of(session);
            boolean serves = broker == c.controller;
            if (flaw == Flaw.THE_FORMER_CONTROLLER_STILL_SERVES && broker == 2) {
                serves = true;
            }
            if (flaw == Flaw.THE_NEW_CONTROLLER_REFUSES && broker == c.controller && c.controller != 2) {
                serves = false;
            }
            return serves ? 0 : ControllerContract.NOT_CONTROLLER;
        }
    }

    private static List<String> failures(Flaw flaw, boolean advertised) throws IllegalAccessException {
        ControllerContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : ControllerContract.class.getDeclaredMethods()) {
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
    void aFlawlessClusterFailsNoContractTest() throws Exception {
        assertThat(failures(Flaw.NONE, true)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = Flaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(Flaw flaw) throws Exception {
        assertThat(failures(flaw, true)).as("a cluster that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoControllerSelectionIsAskedForNothing() throws Exception {
        assertThat(failures(Flaw.NONE, false)).isEmpty();
    }
}
