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
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Proves the topology contract is not vacuous (D1-11, D1-13, D5b-12): a simulated cluster with one deliberate departure
 * fails at least one contract test, and the flawless one fails none. The simulation is a small model of topics,
 * leaders, epochs and brokers whose mutations are serialised, over the observing double for everything else.
 */
class TopologyContractBitesTest {

    enum Flaw {
        NONE,
        ABSENT_TOPIC_REPORTED_PRESENT,
        LEADER_DIFFERS_FROM_WHAT_A_CLIENT_SEES,
        COORDINATOR_DIFFERS_FROM_WHAT_A_CLIENT_IS_TOLD,
        EPOCH_NOT_BUMPED_BY_A_MOVE,
        EPOCH_BUMPED_TWICE_BY_A_MOVE,
        MOVE_NOT_APPLIED,
        TOPIC_ID_REUSED_AFTER_RECREATE,
        BROKERS_NOT_UPDATED,
        DUPLICATE_CREATION_SUCCEEDS,
        CONCURRENT_CREATION_LOST,
        CONCURRENT_MOVE_REFUSED
    }

    /** The simulated cluster. */
    private static final class Model {
        private final Flaw flaw;
        private final List<Integer> brokers = new ArrayList<>();
        private final Map<String, int[]> leaders = new TreeMap<>(); // topic -> leader per partition
        private final Map<String, int[]> epochs = new TreeMap<>();
        private final Map<String, String> ids = new TreeMap<>();
        private int nextId = 1;
        private int moving;

        Model(Flaw flaw, ClusterSpecification spec) {
            this.flaw = flaw;
            for (int i = 0; i < spec.brokers(); i++) {
                brokers.add(i);
            }
            spec.topics().forEach(t -> create(t.name(), t.partitions()));
        }

        private synchronized void create(String topic, int partitions) {
            int[] l = new int[partitions];
            for (int p = 0; p < partitions; p++) {
                l[p] = brokers.get(p % brokers.size());
            }
            leaders.put(topic, l);
            epochs.put(topic, new int[partitions]);
            ids.put(topic, flaw == Flaw.TOPIC_ID_REUSED_AFTER_RECREATE ? "id-fixed" : "id-" + nextId++);
        }

        synchronized void apply(ClusterMutation m) {
            if (m instanceof ClusterMutation.CreateTopic c) {
                if (leaders.containsKey(c.topic().name()) && flaw != Flaw.DUPLICATE_CREATION_SUCCEEDS) {
                    throw new BackendError.AlreadyExists("topic exists");
                }
                if (flaw == Flaw.CONCURRENT_CREATION_LOST && c.topic().name().endsWith("-3")) {
                    return;
                }
                create(c.topic().name(), c.topic().partitions());
            } else if (m instanceof ClusterMutation.DeleteTopic d) {
                if (leaders.remove(d.topic()) == null) {
                    throw new BackendError.NotFound("no such topic");
                }
                epochs.remove(d.topic());
                ids.remove(d.topic());
            } else if (m instanceof ClusterMutation.MoveLeader move) {
                if (flaw == Flaw.CONCURRENT_MOVE_REFUSED && moving++ > 0) {
                    throw new BackendError.ResourceExhausted("a mutation is in flight");
                }
                int[] l = leaders.get(move.partition().topic());
                int[] e = epochs.get(move.partition().topic());
                if (flaw == Flaw.MOVE_NOT_APPLIED) {
                    return;
                }
                int partition = move.partition().partition();
                int target = move.newLeader().value();
                if (l[partition] != target) {
                    l[partition] = target;
                    e[partition] += flaw == Flaw.EPOCH_BUMPED_TWICE_BY_A_MOVE ? 2 : flaw == Flaw.EPOCH_NOT_BUMPED_BY_A_MOVE ? 0 : 1;
                }
            } else if (m instanceof ClusterMutation.AddBroker) {
                if (flaw != Flaw.BROKERS_NOT_UPDATED) {
                    brokers.add(brokers.get(brokers.size() - 1) + 1);
                }
            } else if (m instanceof ClusterMutation.RemoveBroker r) {
                if (flaw != Flaw.BROKERS_NOT_UPDATED) {
                    brokers.remove(Integer.valueOf(r.brokerId().value()));
                }
            }
        }

        synchronized int leaderSeenByClient(String topic, int partition) {
            int leader = leaders.get(topic)[partition];
            return flaw == Flaw.LEADER_DIFFERS_FROM_WHAT_A_CLIENT_SEES ? leader + 100 : leader;
        }

        synchronized int coordinatorTold(String group) {
            int coordinator = brokers.get(Math.abs(group.hashCode()) % brokers.size());
            return flaw == Flaw.COORDINATOR_DIFFERS_FROM_WHAT_A_CLIENT_IS_TOLD ? coordinator + 100 : coordinator;
        }

        synchronized StateValue.TopologyValue topology(StateQuery.Topology q) {
            List<StateValue.TopicTopology> topics = new ArrayList<>();
            for (String name : new java.util.TreeSet<>(q.topics())) {
                if (!leaders.containsKey(name)) {
                    topics.add(flaw == Flaw.ABSENT_TOPIC_REPORTED_PRESENT
                            ? new StateValue.TopicTopology(name, true, "ghost", 1,
                                    List.of(new StateValue.PartitionLeader(0, brokers.get(0), OptionalInt.of(0))))
                            : new StateValue.TopicTopology(name, false, "", 0, List.of()));
                    continue;
                }
                List<StateValue.PartitionLeader> partitions = new ArrayList<>();
                for (int p = 0; p < leaders.get(name).length; p++) {
                    partitions.add(new StateValue.PartitionLeader(p, leaders.get(name)[p], OptionalInt.of(epochs.get(name)[p])));
                }
                topics.add(new StateValue.TopicTopology(name, true, ids.get(name), 1, partitions));
            }
            List<StateValue.GroupCoordinator> coordinators = new ArrayList<>();
            for (String group : new java.util.TreeSet<>(q.groups())) {
                coordinators.add(new StateValue.GroupCoordinator(group, brokers.get(Math.abs(group.hashCode()) % brokers.size())));
            }
            return new StateValue.TopologyValue(new ArrayList<>(brokers), topics, coordinators);
        }
    }

    private static TopologyContract contractFor(Flaw flaw, boolean advertised) {
        Set<CapabilityId> ids = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        ids.addAll(List.of(ClusterMutationContract.MOVE_LEADER, TopicsContract.CREATE_TOPIC, TopicsContract.DELETE_TOPIC,
                BrokerLifecycleContract.ADD_BROKER, BrokerLifecycleContract.REMOVE_BROKER));
        if (advertised) {
            ids.add(TopologyContract.TOPOLOGY);
            ids.add(TopologyContract.LEADER_EPOCH);
        }
        ObservingBackend inner = new ObservingBackend(ids, 128, ObservingBackend.Flaw.NONE);
        Map<String, Model> models = new java.util.concurrent.ConcurrentHashMap<>();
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
                Model model = new Model(flaw, spec);
                models.put(session.id().value(), model);
                return new ClusterSession() {
                    @Override
                    public ClusterSessionId id() {
                        return session.id();
                    }

                    @Override
                    public BootstrapEndpoints bootstrapEndpoints() {
                        return session.bootstrapEndpoints();
                    }

                    @Override
                    public BackendCapabilities runtimeCapabilities() {
                        return session.runtimeCapabilities();
                    }

                    @Override
                    public FaultInjectionPort faults() {
                        return session.faults();
                    }

                    @Override
                    public ClusterMutationPort mutations() {
                        return model::apply;
                    }

                    @Override
                    public ClusterObservationPort observations() {
                        return session.observations();
                    }

                    @Override
                    public StateInspectionPort state() {
                        return request -> new StateSnapshot(
                                request.query(),
                                new StateAnswer.Present(model.topology((StateQuery.Topology) request.query())),
                                OptionalLong.of(0),
                                ConsistencyGuarantee.AT_LEAST_FRONTIER,
                                "topology simulation");
                    }

                    @Override
                    public void close() {
                        session.close();
                    }
                };
            }
        };
        return new TopologyContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<ClusterMutationContract.LeaderView> topologyLeaderView() {
                return Optional.of((session, partition) ->
                        models.get(session.id().value()).leaderSeenByClient(partition.topic(), partition.partition()));
            }

            @Override
            public Optional<CoordinatorRehashContract.CoordinatorView> topologyCoordinatorView() {
                return Optional.of((session, group) -> models.get(session.id().value()).coordinatorTold(group));
            }
        };
    }

    private static List<String> failures(Flaw flaw, boolean advertised) throws IllegalAccessException {
        TopologyContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : TopologyContract.class.getDeclaredMethods()) {
            if (!method.isAnnotationPresent(Test.class)) {
                continue;
            }
            try {
                method.invoke(contract);
            } catch (InvocationTargetException e) {
                if (!(e.getCause() instanceof TestAbortedException)) {
                    failed.add(method.getName() + ": " + e.getCause().getMessage());
                }
            }
        }
        return failed;
    }

    @Test
    void aFlawlessSimulationFailsNoContractTest() throws Exception {
        assertThat(failures(Flaw.NONE, true)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = Flaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(Flaw flaw) throws Exception {
        assertThat(failures(flaw, true)).as("a backend that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoTopologyIsAskedForNothing() throws Exception {
        assertThat(failures(Flaw.NONE, false)).isEmpty();
    }
}
