// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicAutoCreation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;

/**
 * Required of a backend that advertises topic administration: {@code cluster.topic.config},
 * {@code cluster.topic.auto-create}, and the mutations {@code cluster.mutation.create-topic},
 * {@code .delete-topic} and {@code .expand-partitions}. Each test applies only when the capability it
 * proves is advertised, and a backend that does not advertise one must refuse the operation with
 * {@link BackendError.CapabilityMissing} instead of ignoring it.
 *
 * <p>What a topic looks like is read the way a client reads it, so the backend's test class supplies a
 * {@link TopicView} backed by an unmodified Kafka client; advertising any of these without one fails.
 */
public interface TopicsContract extends BackendContractFixture {

    CapabilityId CREATE_TOPIC = new CapabilityId("cluster.mutation.create-topic");
    CapabilityId DELETE_TOPIC = new CapabilityId("cluster.mutation.delete-topic");
    CapabilityId EXPAND_PARTITIONS = new CapabilityId("cluster.mutation.expand-partitions");

    /** One topic as a client sees it. */
    record TopicDescription(String topicId, int partitions, Map<String, String> configs) {}

    /** How a client of the cluster learns about topics. */
    interface TopicView {
        /** The topic as Metadata and DescribeConfigs report it, or empty when the cluster has no such topic. */
        Optional<TopicDescription> describe(ClusterSession session, String topic);

        /**
         * Asks for a topic the way a producer does, allowing the cluster to create it, and reports what exists
         * afterwards; empty when the request did not bring the topic into being.
         */
        Optional<TopicDescription> askForCreatingIt(ClusterSession session, String topic);
    }

    default Optional<TopicView> topicView() {
        return Optional.empty();
    }

    private boolean advertised(CapabilityId id) {
        return createBackend().capabilities().supports(id);
    }

    private void assumeAdvertised(CapabilityId id) {
        Assumptions.assumeTrue(advertised(id), id + " is not advertised, so its contract does not apply");
    }

    private TopicView requireTopicView() {
        return topicView().orElseThrow(() -> new AssertionError(
                "the backend advertises topic administration but its test class supplies no TopicView to prove it"));
    }

    private ClusterSpecification oneBroker(List<TopicSpec> topics) {
        return sampleSpec().withTopics(topics);
    }

    @Test
    default void startupTopicsCarryTheirConfigurationAndReportItBack() {
        assumeAdvertised(CoreCapabilities.TOPIC_CONFIG);
        TopicView view = requireTopicView();
        TopicSpec configured = new TopicSpec("configured", 3, Map.of("retention.ms", "123456", "cleanup.policy", "compact"));

        try (ClusterSession session = createBackend().start(oneBroker(List.of(configured, new TopicSpec("plain", 1))))) {
            TopicDescription seen = view.describe(session, "configured").orElseThrow();

            assertThat(seen.partitions()).isEqualTo(3);
            assertThat(seen.configs()).containsEntry("retention.ms", "123456").containsEntry("cleanup.policy", "compact");
            assertThat(view.describe(session, "plain")).as("a topic without configuration").isPresent();
        }
    }

    @Test
    default void aTopicCreatedWhileTheClusterRunsIsSeenByAClientWithItsIdAndConfiguration() {
        assumeAdvertised(CREATE_TOPIC);
        TopicView view = requireTopicView();

        try (ClusterSession session = createBackend().start(oneBroker(List.of()))) {
            assertThat(view.describe(session, "late")).as("before it is created").isEmpty();

            TopicSpec topic = advertised(CoreCapabilities.TOPIC_CONFIG)
                    ? new TopicSpec("late", 2, Map.of("retention.ms", "999"))
                    : new TopicSpec("late", 2);
            session.mutations().execute(new ClusterMutation.CreateTopic(topic));
            session.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("other", 1)));

            TopicDescription seen = view.describe(session, "late").orElseThrow();
            assertThat(seen.partitions()).isEqualTo(2);
            assertThat(seen.topicId()).as("the topic has an id").isNotBlank();
            assertThat(view.describe(session, "late").orElseThrow().topicId()).as("stable across reads").isEqualTo(seen.topicId());
            assertThat(view.describe(session, "other").orElseThrow().topicId()).as("distinct per topic").isNotEqualTo(seen.topicId());
            if (advertised(CoreCapabilities.TOPIC_CONFIG)) {
                assertThat(seen.configs()).containsEntry("retention.ms", "999");
            }
        }
    }

    @Test
    default void aDeletedTopicIsGoneForAClient() {
        assumeAdvertised(DELETE_TOPIC);
        TopicView view = requireTopicView();

        try (ClusterSession session = createBackend().start(oneBroker(List.of(new TopicSpec("doomed", 1), new TopicSpec("kept", 1))))) {
            assertThat(view.describe(session, "doomed")).as("before the delete").isPresent();

            session.mutations().execute(new ClusterMutation.DeleteTopic("doomed"));

            assertThat(view.describe(session, "doomed")).as("after the delete").isEmpty();
            assertThat(view.describe(session, "kept")).as("another topic is untouched").isPresent();
        }
    }

    @Test
    default void topicIdsAreDistinctStableAndUntouchedByWhatHappensToOtherTopicsAndToTheBrokers() {
        Assumptions.assumeTrue(
                advertised(CoreCapabilities.TOPIC_CONFIG) || advertised(CREATE_TOPIC) || advertised(DELETE_TOPIC),
                "topic administration is not advertised, so its contract does not apply");
        TopicView view = requireTopicView();

        try (ClusterSession session = createBackend().start(
                oneBroker(List.of(new TopicSpec("kept", 2), new TopicSpec("other", 1), new TopicSpec("doomed", 1))))) {
            String kept = view.describe(session, "kept").orElseThrow().topicId();
            String other = view.describe(session, "other").orElseThrow().topicId();
            String doomed = view.describe(session, "doomed").orElseThrow().topicId();
            assertThat(List.of(kept, other, doomed)).as("an id per topic")
                    .allSatisfy(id -> assertThat(id).isNotBlank()).doesNotHaveDuplicates();
            assertThat(view.describe(session, "kept").orElseThrow().topicId()).as("stable across reads").isEqualTo(kept);

            if (advertised(DELETE_TOPIC)) {
                session.mutations().execute(new ClusterMutation.DeleteTopic("doomed"));
                assertThat(view.describe(session, "kept").orElseThrow().topicId())
                        .as("deleting another topic").isEqualTo(kept);
            }
            if (advertised(CREATE_TOPIC)) {
                session.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("late", 1)));
                assertThat(view.describe(session, "kept").orElseThrow().topicId())
                        .as("creating another topic").isEqualTo(kept);
            }
            if (advertised(BrokerLifecycleContract.ADD_BROKER)) {
                session.mutations().execute(ClusterMutation.AddBroker.next());
                assertThat(view.describe(session, "kept").orElseThrow().topicId())
                        .as("adding a broker").isEqualTo(kept);
                assertThat(view.describe(session, "other").orElseThrow().topicId()).isEqualTo(other);
            }
        }
    }

    @Test
    default void aTopicDeletedAndCreatedAgainHasANewId() {
        assumeAdvertised(DELETE_TOPIC);
        assumeAdvertised(CREATE_TOPIC);
        TopicView view = requireTopicView();

        try (ClusterSession session = createBackend().start(oneBroker(List.of(new TopicSpec("doomed", 1))))) {
            String before = view.describe(session, "doomed").orElseThrow().topicId();

            session.mutations().execute(new ClusterMutation.DeleteTopic("doomed"));
            session.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("doomed", 1)));

            assertThat(view.describe(session, "doomed").orElseThrow().topicId())
                    .as("a topic of the same name is not the topic that was deleted")
                    .isNotEqualTo(before);
        }
    }

    @Test
    default void creatingATopicThatExistsFailsInsteadOfDoingNothing() {
        assumeAdvertised(CREATE_TOPIC);

        try (ClusterSession session = createBackend().start(oneBroker(List.of(new TopicSpec("there", 1))))) {
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("there", 1))))
                    .as("a topic that exists is already-exists, not a transport failure (#160)")
                    .isInstanceOf(BackendError.AlreadyExists.class);
        }
    }

    @Test
    default void deletingATopicThatDoesNotExistFailsInsteadOfDoingNothing() {
        assumeAdvertised(DELETE_TOPIC);

        try (ClusterSession session = createBackend().start(oneBroker(List.of()))) {
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.DeleteTopic("not-there")))
                    .as("a topic that does not exist is not-found, not a transport failure (#160)")
                    .isInstanceOf(BackendError.NotFound.class);
        }
    }

    @Test
    default void aConfiguredTopicIsRefusedAtRuntimeWhenConfigurationIsNotAdvertised() {
        assumeAdvertised(CREATE_TOPIC);
        Assumptions.assumeFalse(advertised(CoreCapabilities.TOPIC_CONFIG),
                "topic configuration is advertised, so a configured topic is not refused");

        try (ClusterSession session = createBackend().start(oneBroker(List.of()))) {
            assertThatThrownBy(() -> session.mutations().execute(
                            new ClusterMutation.CreateTopic(new TopicSpec("configured", 1, Map.of("retention.ms", "1")))))
                    .as("configuration is never silently dropped")
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, refused ->
                            assertThat(refused.missing()).contains(CoreCapabilities.TOPIC_CONFIG));
        }
    }

    @Test
    default void aTopicIsGrownToTheRequestedNumberOfPartitions() {
        assumeAdvertised(EXPAND_PARTITIONS);
        TopicView view = requireTopicView();

        try (ClusterSession session = createBackend().start(oneBroker(List.of(new TopicSpec("grow", 1))))) {
            session.mutations().execute(new ClusterMutation.ExpandPartitions("grow", 4));

            assertThat(view.describe(session, "grow").orElseThrow().partitions()).isEqualTo(4);
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.ExpandPartitions("grow", 2)))
                    .as("shrinking is not expanding")
                    .isInstanceOf(BackendError.InvalidArgument.class);
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.ExpandPartitions("no-such-topic", 4)))
                    .isInstanceOf(BackendError.NotFound.class);
        }
    }

    @Test
    default void aClusterWithAutoCreationOnCreatesTheTopicsAClientAsksFor() {
        assumeAdvertised(CoreCapabilities.TOPIC_AUTO_CREATE);
        TopicView view = requireTopicView();

        try (ClusterSession session = createBackend().start(
                oneBroker(List.of()).withAutoCreation(TopicAutoCreation.enabled(4)))) {
            TopicDescription created = view.askForCreatingIt(session, "auto").orElseThrow();

            assertThat(created.partitions()).isEqualTo(4);
            assertThat(view.describe(session, "auto")).as("the topic stays").isPresent();
        }
    }

    @Test
    default void aClusterWithAutoCreationOffNeverCreatesATopicFromARequest() {
        assumeAdvertised(CoreCapabilities.TOPIC_AUTO_CREATE);
        TopicView view = requireTopicView();

        try (ClusterSession session = createBackend().start(oneBroker(List.of()))) {
            assertThat(view.askForCreatingIt(session, "never")).isEmpty();
            assertThat(view.describe(session, "never")).isEmpty();
        }
    }

    @Test
    default void aTopicOperationTheBackendDoesNotAdvertiseIsRefusedNotIgnored() {
        Map<CapabilityId, ClusterMutation> mutations = Map.of(
                CREATE_TOPIC, new ClusterMutation.CreateTopic(new TopicSpec("refused", 1)),
                DELETE_TOPIC, new ClusterMutation.DeleteTopic("refused"),
                EXPAND_PARTITIONS, new ClusterMutation.ExpandPartitions("refused", 2));
        boolean any = false;
        for (var entry : mutations.entrySet()) {
            if (advertised(entry.getKey())) {
                continue;
            }
            any = true;
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                assertThatThrownBy(() -> session.mutations().execute(entry.getValue()))
                        .as("%s is not advertised", entry.getKey())
                        .isInstanceOf(BackendError.CapabilityMissing.class);
            }
        }
        Assumptions.assumeTrue(any, "every topic mutation is advertised, so there is nothing to refuse");
    }

    @Test
    default void aScenarioThatNeedsUnadvertisedTopicConfigurationOrAutoCreationIsRefusedAtPreflight() {
        Map<CapabilityId, ClusterSpecification> specs = Map.of(
                CoreCapabilities.TOPIC_CONFIG,
                sampleSpec().withTopics(List.of(new TopicSpec("configured", 1, Map.of("retention.ms", "1")))),
                CoreCapabilities.TOPIC_AUTO_CREATE,
                sampleSpec().withAutoCreation(TopicAutoCreation.enabled(2)));
        boolean any = false;
        for (var entry : specs.entrySet()) {
            if (advertised(entry.getKey())) {
                continue;
            }
            any = true;
            PreflightResult preflight = createBackend().preflight(
                    entry.getValue(), Set.of(new CapabilityRequirement(entry.getKey())));
            assertThat(preflight).as("%s is not advertised", entry.getKey())
                    .isInstanceOf(PreflightResult.Unsupported.class);
        }
        Assumptions.assumeTrue(any, "both are advertised, so there is nothing to refuse");
    }
}
