// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * A backend that can delete a topic and do nothing else to a cluster: {@code cluster.mutation} and
 * {@code cluster.mutation.delete-topic}, no leader move. It is a legitimate combination, so it must pass
 * the whole suite: the leader-move contract does not apply to it, deleting is proven, and moving a leader
 * is refused with the capability it lacks. The topics are the double's own, a stand-in for what a client
 * would read.
 */
class DeleteOnlyBackendContractTest
        implements CoreBackendContract,
                HonestyContract,
                MutationCapabilityContract,
                ClusterMutationContract,
                TopicsContract {

    private static final BackendCapabilities CAPABILITIES =
            BackendCapabilities.of(CoreCapabilities.CLUSTER_MUTATION, TopicsContract.DELETE_TOPIC);

    @Override
    public ClusterBackend createBackend() {
        InMemoryBackend delegate = new InMemoryBackend();
        return new ClusterBackend() {
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }

            @Override
            public BackendCapabilities capabilities() {
                return CAPABILITIES;
            }

            @Override
            public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
                Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId> missing = CAPABILITIES.missing(required);
                return missing.isEmpty()
                        ? new PreflightResult.Supported()
                        : new PreflightResult.Unsupported(missing, "the double does not provide " + missing);
            }

            @Override
            public ClusterSession start(ClusterSpecification spec) {
                return new Session(delegate.start(spec), spec);
            }
        };
    }

    @Override
    public Optional<TopicView> topicView() {
        return Optional.of(new TopicView() {
            @Override
            public Optional<TopicDescription> describe(ClusterSession session, String topic) {
                return Optional.ofNullable(((Session) session).topics.get(topic));
            }

            @Override
            public Optional<TopicDescription> askForCreatingIt(ClusterSession session, String topic) {
                return describe(session, topic);
            }
        });
    }

    @Test
    void deletingIsAppliedAndMovingALeaderIsRefusedNamingTheMissingCapability() {
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            session.mutations().execute(new ClusterMutation.DeleteTopic("contract-topic"));

            assertThat(topicView().orElseThrow().describe(session, "contract-topic")).isEmpty();
            assertThatThrownBy(() -> session.mutations().execute(
                            new ClusterMutation.MoveLeader(new TopicPartition("contract-topic", 0), new BrokerId(0))))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, refused ->
                            assertThat(refused.missing()).containsExactly(ClusterMutationContract.MOVE_LEADER));
        }
    }

    /** The in-memory session with a topic list behind the one mutation this backend has. */
    private static final class Session implements ClusterSession {
        private final ClusterSession delegate;
        final Map<String, TopicDescription> topics = new LinkedHashMap<>();

        Session(ClusterSession delegate, ClusterSpecification spec) {
            this.delegate = delegate;
            int next = 0;
            for (TopicSpec topic : spec.topics()) {
                topics.put(topic.name(), new TopicDescription("id-" + next++, topic.partitions(), topic.configs()));
            }
        }

        @Override
        public ClusterSessionId id() {
            return delegate.id();
        }

        @Override
        public BootstrapEndpoints bootstrapEndpoints() {
            return delegate.bootstrapEndpoints();
        }

        @Override
        public BackendCapabilities runtimeCapabilities() {
            return CAPABILITIES;
        }

        @Override
        public FaultInjectionPort faults() {
            return delegate.faults();
        }

        @Override
        public ClusterMutationPort mutations() {
            return mutation -> {
                var missing = new java.util.HashSet<>(mutation.requiredCapabilities());
                missing.removeAll(CAPABILITIES.supported());
                if (!missing.isEmpty()) {
                    throw new BackendError.CapabilityMissing(missing, "the double cannot " + mutation.kind());
                }
                String topic = ((ClusterMutation.DeleteTopic) mutation).topic();
                if (topics.remove(topic) == null) {
                    throw new BackendError.NotFound("no topic " + topic);
                }
            };
        }

        @Override
        public ClusterObservationPort observations() {
            return delegate.observations();
        }

        @Override
        public StateInspectionPort state() {
            return delegate.state();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
