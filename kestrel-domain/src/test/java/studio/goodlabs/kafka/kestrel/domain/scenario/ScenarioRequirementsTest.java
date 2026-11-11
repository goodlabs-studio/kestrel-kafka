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
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaVersion;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * A scenario's required capabilities come from its steps and assertions, so what a fault
 * needs (phase, API, error code, action) cannot be left out by whoever wrote the scenario.
 */
class ScenarioRequirementsTest {

    private static final Occurrence THIRD = new Occurrence(3, OccurrenceScope.TOPIC_PARTITION);

    private static CapabilityId id(String value) {
        return new CapabilityId(value);
    }

    private static FaultRule rule(KafkaApiKey api, RequestPhase phase, RuleAction action) {
        return new FaultRule(new RuleId("r"), RequestSelector.of(api, "orders", 0, THIRD), phase, action);
    }

    private static Scenario scenario(Set<CapabilityRequirement> declared, List<Step> steps, List<Assertion> assertions) {
        return new Scenario(
                "s",
                new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), new KafkaVersion(3, 7)),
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
                        id("fault.after-apply-before-response.error.produce.request-timed-out"));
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
    void idsWithoutANameAreStillQualified() {
        FaultRule rule = rule(KafkaApiKey.of(500), RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KafkaErrorCode.of(31000)));

        assertThat(rule.requiredCapabilities()).contains(id("fault.before-apply.error.api-500.code-31000"));
    }

    @Test
    void aDisconnectNeedsAPhaseQualifiedCapability() {
        FaultRule rule = rule(KnownKafkaIds.PRODUCE, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.DisconnectConnection());

        assertThat(rule.requiredCapabilities())
                .containsExactlyInAnyOrder(
                        CoreCapabilities.FAULT_ARMING, id("fault.after-apply-before-response.disconnect"));
    }

    @Test
    void aMutationTriggeredByARuleNeedsBothTheFaultAndTheMutationCapabilities() {
        ClusterMutation move = new ClusterMutation.MoveLeader(new TopicPartition("orders", 0), new BrokerId(1));
        FaultRule rule = rule(KnownKafkaIds.PRODUCE, RequestPhase.BEFORE_APPLY, new RuleAction.ApplyMutation(move));

        assertThat(rule.requiredCapabilities())
                .containsExactlyInAnyOrder(
                        CoreCapabilities.FAULT_ARMING,
                        id("fault.before-apply.mutation.move-leader"),
                        CoreCapabilities.CLUSTER_MUTATION,
                        id("cluster.mutation.move-leader"));
    }

    @Test
    void stepsDeriveTheirCapabilities() {
        ClusterMutation move = new ClusterMutation.MoveLeader(new TopicPartition("orders", 0), new BrokerId(1));

        assertThat(new Step.WaitFor(RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, THIRD))
                        .requiredCapabilities())
                .containsExactly(CoreCapabilities.OBSERVATION);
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
                        id("fault.after-apply-before-response.error.produce.request-timed-out"));
    }

    @Test
    void statedRequirementsAreKeptAlongsideDerivedOnes() {
        Scenario scenario = scenario(
                Set.of(CapabilityRequirement.of("kafka.protocol.3-7")),
                List.of(new Step.WaitFor(RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, THIRD))),
                List.of());

        assertThat(scenario.requiredCapabilities())
                .extracting(CapabilityRequirement::id)
                .containsExactlyInAnyOrder(id("kafka.protocol.3-7"), CoreCapabilities.OBSERVATION);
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
