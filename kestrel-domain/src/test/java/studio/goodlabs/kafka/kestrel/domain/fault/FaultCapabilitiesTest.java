package studio.goodlabs.kafka.kestrel.domain.fault;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Every {@link RuleAction} variant must map to a capability beyond {@code fault.arming}. Java 17 cannot
 * check a switch over a sealed type for exhaustiveness, so this test does: adding a variant without a sample
 * here fails, and adding one without a mapping in {@link FaultCapabilities} fails.
 */
class FaultCapabilitiesTest {

    private static final Map<Class<?>, RuleAction> SAMPLES = Map.of(
            RuleAction.ReturnError.class, new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT),
            RuleAction.DisconnectConnection.class, new RuleAction.DisconnectConnection(),
            RuleAction.Observe.class, new RuleAction.Observe(),
            RuleAction.ApplyMutation.class,
                    new RuleAction.ApplyMutation(
                            new ClusterMutation.MoveLeader(new TopicPartition("orders", 0), new BrokerId(1))));

    private static FaultRule ruleWith(RuleAction action) {
        return new FaultRule(
                new RuleId("rule"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,
                action);
    }

    @Test
    void selectingAGroupRequiresTheMatchCapabilityOfThatApi() {
        FaultRule rule = new FaultRule(
                new RuleId("rule"),
                RequestSelector.ofGroup(KnownKafkaIds.OFFSET_COMMIT, "g1", new Occurrence(2, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KafkaErrorCode.of(30)));

        assertThat(FaultCapabilities.required(rule))
                .extracting(CapabilityId::value)
                .containsExactlyInAnyOrder(
                        "fault.arming",
                        "fault.before-apply.error.api-8.code-30",
                        "fault.match.api-8.group");
    }

    @Test
    void aRuleWithoutAGroupNeedsNoMatchCapability() {
        assertThat(FaultCapabilities.required(ruleWith(new RuleAction.Observe())))
                .extracting(CapabilityId::value)
                .noneMatch(id -> id.startsWith("fault.match."));
    }

    @Test
    void everyRuleActionVariantHasASampleHere() {
        Set<Class<?>> variants = new HashSet<>(Set.of(RuleAction.class.getPermittedSubclasses()));

        assertThat(SAMPLES.keySet())
                .as("a new RuleAction variant needs a sample in this test, and a mapping in FaultCapabilities")
                .isEqualTo(variants);
    }

    @Test
    void everyRuleActionVariantRequiresMoreThanFaultArming() {
        for (RuleAction action : SAMPLES.values()) {
            Set<CapabilityId> required = FaultCapabilities.required(ruleWith(action));

            assertThat(required)
                    .as("%s must require its own qualified capability, not only fault.arming", action)
                    .contains(CoreCapabilities.FAULT_ARMING)
                    .hasSizeGreaterThan(1);
        }
    }
}
