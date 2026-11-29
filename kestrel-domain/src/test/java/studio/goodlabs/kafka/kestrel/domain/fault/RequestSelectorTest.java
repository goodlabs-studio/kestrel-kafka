// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class RequestSelectorTest {

    private static final Occurrence THIRD = new Occurrence(3, OccurrenceScope.TOPIC_PARTITION);

    @Test
    void partitionRequiresTopic() {
        assertThatThrownBy(() ->
                        new RequestSelector(KnownKafkaIds.PRODUCE, Optional.empty(), Optional.of(0), THIRD))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void occurrenceIsOneBased() {
        assertThatThrownBy(() -> new Occurrence(0, OccurrenceScope.CLUSTER))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aGroupIsSelectedByItsExactIdAndIsNeverBlank() {
        RequestSelector selector = RequestSelector.ofGroup(KnownKafkaIds.OFFSET_COMMIT, "g1", THIRD);

        assertThat(selector.group()).contains("g1");
        assertThat(selector.topic()).isEmpty();
        assertThatThrownBy(() -> RequestSelector.ofGroup(KnownKafkaIds.OFFSET_COMMIT, " ", THIRD))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aSelectorWithoutAGroupSelectsEveryGroup() {
        assertThat(RequestSelector.of(KnownKafkaIds.OFFSET_COMMIT, "orders", 0, THIRD).group()).isEmpty();
    }

    @Test
    void aSelectorActsOnlyOnRequestsThatArriveAfterTheArmingUnlessItAsksForThePendingOnes() {
        RequestSelector fetch = new RequestSelector(KnownKafkaIds.FETCH, Optional.empty(), Optional.empty(), THIRD);

        assertThat(fetch.includePending()).isFalse();
        assertThat(fetch.includingPending().includePending()).isTrue();
        assertThat(FaultCapabilities.required(new FaultRule(new RuleId("r"), fetch, RequestPhase.BEFORE_APPLY,
                        new RuleAction.ReturnError(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(70))))
                .stream().map(c -> c.value()).toList()).doesNotContain("fault.match.api-1.pending");
        assertThat(FaultCapabilities.required(new FaultRule(new RuleId("r"), fetch.includingPending(), RequestPhase.BEFORE_APPLY,
                        new RuleAction.ReturnError(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(70))))
                .stream().map(c -> c.value()).toList())
                .contains("fault.match.api-1.pending", "fault.before-apply.error.api-1.code-70");
        // The other predicates survive it, and it survives them.
        assertThat(fetch.includingPending().onBroker(1).includePending()).isTrue();
        assertThat(fetch.onBroker(1).includingPending().broker()).contains(1);
    }

    @Test
    void aRuleThatActsOnAPendingRequestOnlyReturnsAnErrorBeforeApplyOrObserves() {
        RequestSelector pending = new RequestSelector(KnownKafkaIds.FETCH, Optional.empty(), Optional.empty(), THIRD).includingPending();

        new FaultRule(new RuleId("ok"), pending, RequestPhase.BEFORE_APPLY, new RuleAction.Observe());
        assertThatThrownBy(() -> new FaultRule(new RuleId("late"), pending, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.ReturnError(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(70))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FaultRule(new RuleId("drop"), pending, RequestPhase.BEFORE_APPLY, new RuleAction.DisconnectConnection()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fullySpecifiedSelectorIsBuiltByFactory() {
        RequestSelector selector = RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, THIRD);

        assertThat(selector.topic()).contains("orders");
        assertThat(selector.partition()).contains(0);
    }
}
