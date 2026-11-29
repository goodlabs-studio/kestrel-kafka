// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
            RuleAction.ReturnPartitionError.class, new RuleAction.ReturnPartitionError(KnownKafkaIds.REQUEST_TIMED_OUT),
            RuleAction.PatchResponse.class, new RuleAction.PatchResponse(java.util.List.of(new ResponsePatch.SetThrottle(100))),
            RuleAction.DisconnectConnection.class, new RuleAction.DisconnectConnection(),
            RuleAction.ResetConnection.class, new RuleAction.ResetConnection(),
            RuleAction.Observe.class, new RuleAction.Observe(),
            RuleAction.HoldRequest.class, new RuleAction.HoldRequest(),
            RuleAction.WithholdResponse.class, new RuleAction.WithholdResponse(),
            RuleAction.ApplyMutation.class,
                    new RuleAction.ApplyMutation(
                            new ClusterMutation.MoveLeader(new TopicPartition("orders", 0), new BrokerId(1))));

    private static FaultRule ruleWith(RuleAction action) {
        RequestPhase phase = action instanceof RuleAction.WithholdResponse || action instanceof RuleAction.PatchResponse
                ? RequestPhase.BEFORE_SEND
                : RequestPhase.BEFORE_APPLY;
        return new FaultRule(
                new RuleId("rule"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                phase,
                action);
    }

    @Test
    void aRequestHoldNeedsTheHoldCellOfItsApiAndAResponseHoldTheWithholdCell() {
        assertThat(FaultCapabilities.required(ruleWith(new RuleAction.HoldRequest())))
                .extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.before-apply.hold.api-0.signal");
        FaultRule onCommit = new FaultRule(
                new RuleId("rule"),
                RequestSelector.ofGroup(KnownKafkaIds.OFFSET_COMMIT, "g1", new Occurrence(2, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_SEND,
                new RuleAction.WithholdResponse());
        assertThat(FaultCapabilities.required(onCommit))
                .extracting(CapabilityId::value)
                .containsExactlyInAnyOrder(
                        "fault.arming", "fault.before-send.withhold.api-8.signal", "fault.match.api-8.group");
    }

    @Test
    void aTimedReleaseNeedsTheBoundCellNotTheSignalCell() {
        assertThat(FaultCapabilities.required(ruleWith(RuleAction.HoldRequest.after(java.time.Duration.ofMillis(300)))))
                .extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.before-apply.hold.api-0.bound");
        FaultRule withheld = new FaultRule(
                new RuleId("rule"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_SEND,
                RuleAction.WithholdResponse.after(java.time.Duration.ofSeconds(1)));
        assertThat(FaultCapabilities.required(withheld))
                .extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.before-send.withhold.api-0.bound");
    }

    @Test
    void aReleaseBoundIsPositiveAndBounded() {
        for (java.time.Duration bad : new java.time.Duration[] {
                java.time.Duration.ZERO, java.time.Duration.ofMillis(-5), java.time.Duration.ofNanos(10),
                RuleAction.MAX_RELEASE_AFTER.plusMillis(1)}) {
            assertThatThrownBy(() -> RuleAction.HoldRequest.after(bad)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> RuleAction.WithholdResponse.after(bad)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(RuleAction.HoldRequest.after(RuleAction.MAX_RELEASE_AFTER).releaseAfter()).isPresent();
    }

    @Test
    void aHoldIsOnlyEverBeforeApplyAndAWithheldResponseOnlyBeforeSend() {
        RequestSelector selector =
                RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.CLUSTER));
        for (RequestPhase phase : new RequestPhase[] {RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, RequestPhase.BEFORE_SEND}) {
            assertThatThrownBy(() -> new FaultRule(new RuleId("r"), selector, phase, new RuleAction.HoldRequest()))
                    .as("a request is held before it is applied, never at %s", phase)
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (RequestPhase phase : new RequestPhase[] {RequestPhase.BEFORE_APPLY, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE}) {
            assertThatThrownBy(() -> new FaultRule(new RuleId("r"), selector, phase, new RuleAction.WithholdResponse()))
                    .as("a response is withheld before it is sent, never at %s", phase)
                    .isInstanceOf(IllegalArgumentException.class);
        }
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
