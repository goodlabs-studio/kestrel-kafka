// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicAutoCreation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * A scenario's required capabilities come from its steps and assertions, so what a fault
 * needs (phase, API, error code, action) cannot be left out by whoever wrote the scenario.
 */
class ScenarioRequirementsTest {

    private static final Occurrence THIRD = new Occurrence(3, OccurrenceScope.TOPIC_PARTITION);

    @Test
    void aClusterOffDefaultEndpointsRequiresTheEndpointsCapabilityAndADefaultOneDoesNot() {
        Scenario plain = scenario(Set.of(), List.of(), List.of());
        Scenario advertising = new Scenario(
                "s",
                plain.cluster().withEndpoints(BrokerEndpoints.advertising("0.0.0.0", "host.docker.internal")),
                Set.of(), List.of(), List.of(), Duration.ofSeconds(30));

        assertThat(plain.requiredCapabilities()).extracting(CapabilityRequirement::id)
                .doesNotContain(CoreCapabilities.CLUSTER_ENDPOINTS);
        assertThat(advertising.requiredCapabilities()).extracting(CapabilityRequirement::id)
                .contains(CoreCapabilities.CLUSTER_ENDPOINTS);
    }

    @Test
    void topicConfigurationAndAutoCreationAreRequiredOnlyWhenAskedFor() {
        Scenario plain = scenario(Set.of(), List.of(), List.of());
        ClusterSpecification configured = plain.cluster().withTopics(List.of(new TopicSpec("t", 1, java.util.Map.of("retention.ms", "1"))));
        ClusterSpecification autoCreating = plain.cluster().withAutoCreation(TopicAutoCreation.enabled(3));

        assertThat(requirementsOf(plain.cluster())).doesNotContain(CoreCapabilities.TOPIC_CONFIG, CoreCapabilities.TOPIC_AUTO_CREATE);
        assertThat(requirementsOf(configured)).contains(CoreCapabilities.TOPIC_CONFIG).doesNotContain(CoreCapabilities.TOPIC_AUTO_CREATE);
        assertThat(requirementsOf(autoCreating)).contains(CoreCapabilities.TOPIC_AUTO_CREATE).doesNotContain(CoreCapabilities.TOPIC_CONFIG);
    }

    private static Set<CapabilityId> requirementsOf(ClusterSpecification cluster) {
        Scenario scenario = new Scenario("s", cluster, Set.of(), List.of(), List.of(), Duration.ofSeconds(30));
        return scenario.requiredCapabilities().stream().map(CapabilityRequirement::id).collect(java.util.stream.Collectors.toSet());
    }

    @Test
    void aTopicMutationNeedsTheMutationCapabilityOfItsKindAndConfigurationOnlyWhenItCarriesSome() {
        assertThat(new ClusterMutation.CreateTopic(new TopicSpec("t", 1)).requiredCapabilities())
                .containsExactlyInAnyOrder(CoreCapabilities.CLUSTER_MUTATION, id("cluster.mutation.create-topic"));
        assertThat(new ClusterMutation.CreateTopic(new TopicSpec("t", 1, java.util.Map.of("a", "b"))).requiredCapabilities())
                .containsExactlyInAnyOrder(CoreCapabilities.CLUSTER_MUTATION, id("cluster.mutation.create-topic"), CoreCapabilities.TOPIC_CONFIG);
        assertThat(new ClusterMutation.DeleteTopic("t").requiredCapabilities())
                .contains(id("cluster.mutation.delete-topic"));
        assertThat(new ClusterMutation.ExpandPartitions("t", 2).requiredCapabilities())
                .contains(id("cluster.mutation.expand-partitions"));
    }

    @Test
    void aBrokerMutationNeedsTheMutationCapabilityOfItsKind() {
        assertThat(ClusterMutation.AddBroker.next().requiredCapabilities())
                .containsExactlyInAnyOrder(CoreCapabilities.CLUSTER_MUTATION, id("cluster.mutation.add-broker"));
        assertThat(new ClusterMutation.RemoveBroker(new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(1)).requiredCapabilities())
                .containsExactlyInAnyOrder(CoreCapabilities.CLUSTER_MUTATION, id("cluster.mutation.remove-broker"));
    }

    private static CapabilityId id(String value) {
        return new CapabilityId(value);
    }

    private static FaultRule rule(KafkaApiKey api, RequestPhase phase, RuleAction action) {
        return new FaultRule(new RuleId("r"), RequestSelector.of(api, "orders", 0, THIRD), phase, action);
    }

    private static Scenario scenario(Set<CapabilityRequirement> declared, List<Step> steps, List<Assertion> assertions) {
        return new Scenario(
                "s",
                new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)),
                declared,
                steps,
                assertions,
                Duration.ofSeconds(30));
    }

    private static ProtocolAssertion assertion(String name, Set<CapabilityRequirement> requires) {
        return new ProtocolAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public Set<CapabilityRequirement> requires() {
                return requires;
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                return AssertionResult.pass(name);
            }
        };
    }

    @Test
    void anAfterApplyErrorNeedsACapabilityQualifiedByPhaseApiAndErrorCode() {
        FaultRule timeout = rule(
                KnownKafkaIds.PRODUCE,
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT));

        assertThat(timeout.requiredCapabilities())
                .containsExactlyInAnyOrder(
                        CoreCapabilities.FAULT_ARMING,
                        id("fault.after-apply-before-response.error.api-0.code-7"));
    }

    @Test
    void differentErrorCodesPhasesAndApisNeedDifferentCapabilities() {
        // A backend may answer REQUEST_TIMED_OUT after applying a Produce but not NOT_LEADER_OR_FOLLOWER.
        FaultRule a = rule(KnownKafkaIds.PRODUCE, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT));
        FaultRule b = rule(KnownKafkaIds.PRODUCE, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.ReturnError(KnownKafkaIds.NOT_LEADER_OR_FOLLOWER));
        FaultRule c = rule(KnownKafkaIds.PRODUCE, RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT));
        FaultRule d = rule(KnownKafkaIds.FETCH, RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT));

        assertThat(List.of(a, b, c, d).stream().map(FaultRule::requiredCapabilities).distinct())
                .hasSize(4);
    }

    @Test
    void capabilityIdsUseNumericKafkaIdsWhetherOrNotTheRegistryKnowsThem() {
        // Names come from a registry that grows. An id built from a name would change when a
        // name is added although the Kafka API and error are the same, so the number is canonical.
        FaultRule known = rule(KnownKafkaIds.PRODUCE, RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT));
        FaultRule unknown = rule(KafkaApiKey.of(500), RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KafkaErrorCode.of(31000)));
        FaultRule negative = rule(KnownKafkaIds.PRODUCE, RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KnownKafkaIds.UNKNOWN_SERVER_ERROR));

        assertThat(known.requiredCapabilities()).contains(id("fault.before-apply.error.api-0.code-7"));
        assertThat(unknown.requiredCapabilities()).contains(id("fault.before-apply.error.api-500.code-31000"));
        assertThat(negative.requiredCapabilities()).contains(id("fault.before-apply.error.api-0.code-neg1"));
        assertThat(known.requiredCapabilities()).noneMatch(c -> c.value().toLowerCase().contains("produce"));
    }

    @Test
    void aDisconnectNeedsACapabilityQualifiedByPhaseAndApi() {
        FaultRule produce = rule(KnownKafkaIds.PRODUCE, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.DisconnectConnection());
        FaultRule fetch = rule(KnownKafkaIds.FETCH, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.DisconnectConnection());

        assertThat(produce.requiredCapabilities())
                .containsExactlyInAnyOrder(
                        CoreCapabilities.FAULT_ARMING, id("fault.after-apply-before-response.disconnect.api-0"));
        // A backend can disconnect after applying a Produce without being able to do it for a Fetch.
        assertThat(fetch.requiredCapabilities()).isNotEqualTo(produce.requiredCapabilities());
    }

    @Test
    void aMutationTriggeredByARuleNeedsItsOwnCapabilityQualifiedByApiNotTheStandaloneOnes() {
        ClusterMutation move = new ClusterMutation.MoveLeader(new TopicPartition("orders", 0), new BrokerId(1));
        FaultRule onProduce = rule(KnownKafkaIds.PRODUCE, RequestPhase.BEFORE_APPLY, new RuleAction.ApplyMutation(move));
        FaultRule onFetch = rule(KnownKafkaIds.FETCH, RequestPhase.BEFORE_APPLY, new RuleAction.ApplyMutation(move));

        assertThat(onProduce.requiredCapabilities())
                .containsExactlyInAnyOrder(
                        CoreCapabilities.FAULT_ARMING, id("fault.before-apply.mutation.api-0.move-leader"));
        // A mutation applied because a request matched is a different operation from a standalone
        // one, so a backend may support either without the other.
        assertThat(onProduce.requiredCapabilities())
                .doesNotContain(CoreCapabilities.CLUSTER_MUTATION, id("cluster.mutation.move-leader"));
        assertThat(onFetch.requiredCapabilities()).isNotEqualTo(onProduce.requiredCapabilities());
    }

    @Test
    void stepsDeriveTheirCapabilities() {
        ClusterMutation move = new ClusterMutation.MoveLeader(new TopicPartition("orders", 0), new BrokerId(1));

        assertThat(new Step.PrepareObservation(new RuleId("observe"), RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, THIRD))
                        .requiredCapabilities())
                .containsExactlyInAnyOrder(
                        CoreCapabilities.FAULT_ARMING,
                        id("fault.observe.api-0"),
                        CoreCapabilities.OBSERVATION,
                        id("observation.event.rule-armed"),
                        id("observation.event.request-observed"),
                        id("observation.event.rule-matched"));
        assertThat(new Step.PrepareObservation(new RuleId("heartbeat"), RequestSelector.ofGroup(
                studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(12), "group", THIRD)).requiredCapabilities())
                .contains(id("fault.observe.api-12"), id("fault.match.api-12.group"));
        assertThat(new Step.Mutate(move).requiredCapabilities())
                .containsExactlyInAnyOrder(CoreCapabilities.CLUSTER_MUTATION, id("cluster.mutation.move-leader"));
    }

    @Test
    void aScenarioCannotUnderDeclareWhatItsStepsNeed() {
        FaultRule timeout = rule(KnownKafkaIds.PRODUCE, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT));
        Scenario scenario = scenario(Set.of(), List.of(new Step.Inject(timeout)), List.of());

        assertThat(scenario.requirements()).isEmpty();
        assertThat(scenario.requiredCapabilities())
                .extracting(CapabilityRequirement::id)
                .containsExactlyInAnyOrder(
                        CoreCapabilities.FAULT_ARMING,
                        id("fault.after-apply-before-response.error.api-0.code-7"));
    }

    @Test
    void statedRequirementsAreKeptAlongsideDerivedOnes() {
        Scenario scenario = scenario(
                Set.of(CapabilityRequirement.of("kafka.protocol.3-7")),
                List.of(new Step.PrepareObservation(new RuleId("observe"), RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, THIRD))),
                List.of());

        assertThat(scenario.requiredCapabilities())
                .extracting(CapabilityRequirement::id)
                .contains(id("kafka.protocol.3-7"), CoreCapabilities.OBSERVATION, id("observation.event.rule-matched"));
    }

    @Test
    void assertionsNeedObservationUnlessTheyStateMore() {
        ProtocolAssertion plain = new ProtocolAssertion() {
            @Override
            public String name() {
                return "plain";
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                return AssertionResult.pass(name());
            }
        };
        ProtocolAssertion readsState = assertion(
                "reads-state",
                Set.of(
                        new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                        new CapabilityRequirement(CoreCapabilities.STATE_INSPECTION)));

        assertThat(scenario(Set.of(), List.of(), List.of(plain)).requiredCapabilities())
                .extracting(CapabilityRequirement::id)
                .containsExactly(CoreCapabilities.OBSERVATION);
        assertThat(scenario(Set.of(), List.of(), List.of(readsState)).requiredCapabilities())
                .extracting(CapabilityRequirement::id)
                .containsExactlyInAnyOrder(CoreCapabilities.OBSERVATION, CoreCapabilities.STATE_INSPECTION);
    }
}
