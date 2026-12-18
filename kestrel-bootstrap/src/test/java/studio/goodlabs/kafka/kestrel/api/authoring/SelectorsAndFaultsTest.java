// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api.authoring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import org.junit.jupiter.api.Tag;

/** The selector and fault factories build exactly the rules the raw constructors did, and name the phase in the method (#445.2). */
@Tag("slice:S8")
class SelectorsAndFaultsTest {

    private static final RuleId ID = new RuleId("r");

    @Test
    void aProduceSelectorIsTheRawThreePartValueTheExamplesSpelledOut() {
        RequestSelector raw = RequestSelector.of(
                KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));

        assertThat(Selectors.produce("orders", 0).build()).isEqualTo(raw);
        assertThat(Selectors.produce("orders", 0).nth(3).build().occurrence()).isEqualTo(new Occurrence(3, OccurrenceScope.TOPIC_PARTITION));
    }

    @Test
    void theLifetimeAndTheScopeOfTheCountAreSeparateAndExplicit() {
        assertThat(Selectors.produce("t", 1).times(3).build().occurrence()).isEqualTo(new Occurrence(1, OccurrenceScope.TOPIC_PARTITION, 3));
        assertThat(Selectors.produce("t", 1).nth(2).persistently().build().occurrence())
                .isEqualTo(Occurrence.persistent(2, OccurrenceScope.TOPIC_PARTITION));
        assertThat(Selectors.produce("t", 1).perBroker().build().occurrence().scope()).isEqualTo(OccurrenceScope.BROKER);
        assertThat(Selectors.produce("t", 1).clusterWide().build().occurrence().scope()).isEqualTo(OccurrenceScope.CLUSTER);
        assertThat(Selectors.request(KnownKafkaIds.PRODUCE).build().occurrence().scope())
                .as("no partition named, so counted across the cluster").isEqualTo(OccurrenceScope.CLUSTER);
    }

    @Test
    void thePredicatesOfTheSelectorAreCarriedWithoutLosingAny() {
        RequestSelector selector = Selectors.request(KnownKafkaIds.OFFSET_FETCH).group("g").broker(2).includePending().build();

        assertThat(selector.api()).isEqualTo(KnownKafkaIds.OFFSET_FETCH);
        assertThat(selector.group()).isEqualTo(Optional.of("g"));
        assertThat(selector.broker()).isEqualTo(Optional.of(2));
        assertThat(selector.includePending()).isTrue();
        assertThat(Selectors.fetch("t", 0).build().api()).isEqualTo(KnownKafkaIds.FETCH);
    }

    @Test
    void aDescriptionIsImmutableSoRefiningItNeverChangesTheOneItCameFrom() {
        Selectors.Request base = Selectors.produce("t", 0);

        base.nth(5).persistently();

        assertThat(base.build().occurrence()).isEqualTo(new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));
    }

    @Test
    void whatTheSelectorRefusesTheFactoryRefusesAtTheSameBoundary() {
        assertThatThrownBy(() -> Selectors.produce("t", 0).nth(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Selectors.produce("t", 0).times(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Selectors.request(KnownKafkaIds.PRODUCE).partition(0).build())
                .as("a partition needs a topic").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Selectors.request(KnownKafkaIds.PRODUCE).perTopicPartition().build())
                .as("a per-topic-partition count needs both").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Selectors.request(KnownKafkaIds.PRODUCE).broker(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void eachFaultFactoryNamesItsPhaseAndBuildsTheExistingRule() {
        RequestSelector selector = Selectors.produce("t", 0).build();

        assertThat(Faults.loseResponseAfterApply(ID, selector)).isEqualTo(
                new FaultRule(ID, selector, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, new RuleAction.DisconnectConnection()));
        assertThat(Faults.failBeforeApply(ID, selector, KnownKafkaIds.NOT_LEADER_OR_FOLLOWER)).isEqualTo(
                new FaultRule(ID, selector, RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KnownKafkaIds.NOT_LEADER_OR_FOLLOWER)));
        assertThat(Faults.withholdResponse(ID, selector)).isEqualTo(
                new FaultRule(ID, selector, RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));
        assertThat(Faults.holdRequest(ID, selector)).isEqualTo(
                new FaultRule(ID, selector, RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest()));
        ResponsePatch patch = new ResponsePatch.DropBroker(1);
        assertThat(Faults.patchResponse(ID, selector, patch)).isEqualTo(
                new FaultRule(ID, selector, RequestPhase.BEFORE_SEND, new RuleAction.PatchResponse(List.of(patch))));
    }

    @Test
    void aFactoryNeverLetsARuleThatTheRuleItselfRefusesThrough() {
        RequestSelector pending = Selectors.produce("t", 0).includePending().build();

        assertThatThrownBy(() -> Faults.holdRequest(ID, pending)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Faults.failBeforeApply(ID, pending, null)).isInstanceOf(NullPointerException.class);
    }
}
