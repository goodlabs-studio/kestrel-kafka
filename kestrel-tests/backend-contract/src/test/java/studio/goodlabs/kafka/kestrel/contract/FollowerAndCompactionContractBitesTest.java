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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * Proves the follower fetch and the compaction contracts are not vacuous: a small simulation with exactly one deliberate
 * departure fails at least one contract test, and the flawless one fails none.
 */
class FollowerAndCompactionContractBitesTest {

    // ---- the plumbing: a backend whose mutations and traffic are the simulation's, over the observing double for the rest ----

    private static <M> ClusterBackend backendOver(Set<CapabilityId> extra, Map<String, M> models, Function<ClusterSpecification, M> create,
            java.util.function.BiConsumer<M, ClusterMutation> apply) {
        Set<CapabilityId> ids = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        ids.addAll(extra);
        ObservingBackend inner = new ObservingBackend(ids, 128, ObservingBackend.Flaw.NONE);
        return new ClusterBackend() {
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
                M model = create.apply(spec);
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
                        return mutation -> apply.accept(model, mutation);
                    }

                    @Override
                    public ClusterObservationPort observations() {
                        return session.observations();
                    }

                    @Override
                    public StateInspectionPort state() {
                        return session.state();
                    }

                    @Override
                    public void close() {
                        session.close();
                    }
                };
            }
        };
    }

    private static List<String> failures(Class<?> contractType, Object contract) throws IllegalAccessException {
        List<String> failed = new ArrayList<>();
        for (Method method : contractType.getDeclaredMethods()) {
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

    // ---- follower fetch ----

    enum FollowerFlaw {
        NONE,
        /** Naming a follower moves the leadership to it. */
        FOLLOWER_TAKES_THE_LEADERSHIP,
        /** Every broker serves once any follower is named. */
        EVERY_BROKER_SERVES,
        /** Naming none does not restore the leader alone. */
        RESTORE_IGNORED,
        /** A broker the cluster does not have is accepted. */
        UNKNOWN_BROKER_ACCEPTED,
        /** A partition the cluster does not have is accepted. */
        UNKNOWN_PARTITION_ACCEPTED,
        /** A change that is refused is applied all the same. */
        REFUSED_CHANGE_STILL_APPLIED
    }

    private static final class Followers {
        final FollowerFlaw flaw;
        int leader = 1;
        final Set<Integer> named = new HashSet<>();

        Followers(FollowerFlaw flaw) {
            this.flaw = flaw;
        }

        synchronized void apply(ClusterMutation mutation) {
            ClusterMutation.SetFollowers change = (ClusterMutation.SetFollowers) mutation;
            boolean unknownBroker = change.followers().stream().anyMatch(b -> b.value() > 2);
            boolean unknownPartition = !change.partition().equals(FollowerFetchContract.PARTITION);
            if (flaw == FollowerFlaw.REFUSED_CHANGE_STILL_APPLIED && (unknownBroker || unknownPartition)) {
                change.followers().forEach(b -> named.add(b.value()));
            }
            if (unknownBroker && flaw != FollowerFlaw.UNKNOWN_BROKER_ACCEPTED) {
                throw new BackendError.NotFound("no such broker");
            }
            if (unknownPartition && flaw != FollowerFlaw.UNKNOWN_PARTITION_ACCEPTED) {
                throw new BackendError.NotFound("no such partition");
            }
            if (unknownPartition) {
                return;
            }
            if (change.followers().isEmpty() && flaw == FollowerFlaw.RESTORE_IGNORED) {
                return;
            }
            named.clear();
            change.followers().forEach(b -> named.add(b.value()));
            if (flaw == FollowerFlaw.FOLLOWER_TAKES_THE_LEADERSHIP && !named.isEmpty()) {
                leader = named.iterator().next();
            }
        }

        synchronized int fetchError(int broker) {
            if (broker == leader || named.contains(broker)) {
                return 0;
            }
            return flaw == FollowerFlaw.EVERY_BROKER_SERVES && !named.isEmpty() ? 0 : FollowerFetchContract.NOT_LEADER_OR_FOLLOWER;
        }
    }

    private static FollowerFetchContract followerContract(FollowerFlaw flaw, boolean advertised) {
        Map<String, Followers> models = new ConcurrentHashMap<>();
        ClusterBackend backend = backendOver(
                advertised ? Set.of(FollowerFetchContract.SET_FOLLOWERS) : Set.of(), models, spec -> new Followers(flaw),
                (model, mutation) -> model.apply(mutation));
        return new FollowerFetchContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<FollowerView> followerView() {
                return Optional.of(new FollowerView() {
                    @Override
                    public int leaderOf(ClusterSession session, TopicPartition partition) {
                        return models.get(session.id().value()).leader;
                    }

                    @Override
                    public int fetchErrorFrom(ClusterSession session, int broker, TopicPartition partition) {
                        return models.get(session.id().value()).fetchError(broker);
                    }
                });
            }
        };
    }

    @Test
    void aFlawlessFollowerSimulationFailsNoContractTest() throws Exception {
        assertThat(failures(FollowerFetchContract.class, followerContract(FollowerFlaw.NONE, true))).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = FollowerFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyFollowerDepartureIsCaught(FollowerFlaw flaw) throws Exception {
        assertThat(failures(FollowerFetchContract.class, followerContract(flaw, true)))
                .as("a backend that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoFollowersIsAskedForNothing() throws Exception {
        assertThat(failures(FollowerFetchContract.class, followerContract(FollowerFlaw.NONE, false))).isEmpty();
    }

    // ---- compaction ----

    enum CompactionFlaw {
        NONE,
        /** The record a later one supersedes is kept. */
        KEEPS_THE_SUPERSEDED_RECORD,
        /** The latest record of a key is dropped with the older ones. */
        DROPS_THE_LATEST_RECORD,
        /** The records that remain are renumbered from the start. */
        RENUMBERS_THE_OFFSETS,
        /** A second compaction removes more. */
        SECOND_COMPACTION_CHANGES_THE_LOG,
        /** A cluster with nothing to compact refuses the mutation. */
        REFUSES_WHEN_THERE_IS_NOTHING_TO_COMPACT,
        /** The compaction does nothing at all. */
        NOTHING_IS_COMPACTED
    }

    private static final class Log {
        final CompactionFlaw flaw;
        final Map<String, List<String>> keys = new LinkedHashMap<>(); // topic -> key of each record, by offset
        final Map<String, List<Long>> offsets = new LinkedHashMap<>();
        final Set<String> compactTopics = new HashSet<>();
        int compactions;

        Log(CompactionFlaw flaw, ClusterSpecification spec) {
            this.flaw = flaw;
            spec.topics().forEach(t -> {
                if ("compact".equals(t.configs().get("cleanup.policy"))) {
                    compactTopics.add(t.name());
                }
            });
        }

        synchronized void produce(String topic, String key) {
            List<String> k = keys.computeIfAbsent(topic, x -> new ArrayList<>());
            List<Long> o = offsets.computeIfAbsent(topic, x -> new ArrayList<>());
            o.add((long) k.size());
            k.add(key);
        }

        synchronized void compact() {
            if (compactTopics.isEmpty() && flaw == CompactionFlaw.REFUSES_WHEN_THERE_IS_NOTHING_TO_COMPACT) {
                throw new BackendError.NotFound("nothing to compact");
            }
            compactions++;
            if (flaw == CompactionFlaw.NOTHING_IS_COMPACTED) {
                return;
            }
            for (String topic : compactTopics) {
                List<String> k = keys.getOrDefault(topic, List.of());
                List<Long> o = offsets.get(topic);
                if (o == null) {
                    continue;
                }
                List<Long> kept = new ArrayList<>();
                List<String> keptKeys = new ArrayList<>();
                for (int i = 0; i < o.size(); i++) {
                    boolean superseded = k.subList(i + 1, k.size()).contains(k.get(i));
                    boolean latest = !superseded;
                    boolean keep = flaw == CompactionFlaw.KEEPS_THE_SUPERSEDED_RECORD || latest;
                    if (flaw == CompactionFlaw.DROPS_THE_LATEST_RECORD && latest && i != k.size() - 1 && k.indexOf(k.get(i)) != i) {
                        keep = false;
                    }
                    if (flaw == CompactionFlaw.DROPS_THE_LATEST_RECORD && latest && k.get(i).equals("k2")) {
                        keep = false;
                    }
                    if (flaw == CompactionFlaw.SECOND_COMPACTION_CHANGES_THE_LOG && compactions > 1 && i == 0) {
                        keep = false;
                    }
                    if (keep) {
                        kept.add(o.get(i));
                        keptKeys.add(k.get(i));
                    }
                }
                if (flaw == CompactionFlaw.RENUMBERS_THE_OFFSETS) {
                    for (int i = 0; i < kept.size(); i++) {
                        kept.set(i, (long) i);
                    }
                }
                offsets.put(topic, kept);
                keys.put(topic, keptKeys);
            }
        }

        synchronized List<Long> offsetsOf(String topic) {
            return new ArrayList<>(offsets.getOrDefault(topic, List.of()));
        }
    }

    private static CompactionContract compactionContract(CompactionFlaw flaw, boolean advertised) {
        Map<String, Log> models = new ConcurrentHashMap<>();
        Set<CapabilityId> extra = advertised ? Set.of(CompactionContract.COMPACT_LOGS, CoreCapabilities.TOPIC_CONFIG) : Set.of();
        ClusterBackend backend = backendOver(extra, models, spec -> new Log(flaw, spec), (model, mutation) -> model.compact());
        return new CompactionContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<CompactionTraffic> compactionTraffic() {
                return Optional.of(new CompactionTraffic() {
                    @Override
                    public void produce(ClusterSession session, String topic, String key, String value) {
                        models.get(session.id().value()).produce(topic, key);
                    }

                    @Override
                    public List<Long> offsetsOnDisk(ClusterSession session, String topic) {
                        return models.get(session.id().value()).offsetsOf(topic);
                    }
                });
            }
        };
    }

    @Test
    void aFlawlessCompactionSimulationFailsNoContractTest() throws Exception {
        assertThat(failures(CompactionContract.class, compactionContract(CompactionFlaw.NONE, true))).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = CompactionFlaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyCompactionDepartureIsCaught(CompactionFlaw flaw) throws Exception {
        assertThat(failures(CompactionContract.class, compactionContract(flaw, true)))
                .as("a backend that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoCompactionIsAskedForNothing() throws Exception {
        assertThat(failures(CompactionContract.class, compactionContract(CompactionFlaw.NONE, false))).isEmpty();
    }
}
