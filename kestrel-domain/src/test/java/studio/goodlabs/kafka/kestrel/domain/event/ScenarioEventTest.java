// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ScenarioEventTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void ruleArmedIsRuleLevelAndHasNoRequest() {
        ScenarioEvent.RuleArmed armed =
                new ScenarioEvent.RuleArmed(new EventId("e1"), 1, NOW, new RuleId("r1"), Optional.empty());

        assertThat(armed.ruleId()).isEqualTo(new RuleId("r1"));
        assertThat(ScenarioEvent.RuleArmed.class.getRecordComponents())
                .extracting(component -> component.getName())
                .doesNotContain("requestId");
    }

    @Test
    void eventCannotCauseItself() {
        assertThatThrownBy(() -> new ScenarioEvent.ConnectionClosed(
                        new EventId("e1"), 1, NOW, ConnectionCloseReason.PEER, Optional.empty(), Optional.of(new EventId("e1"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void sequenceStartsAtOneSoZeroNeverMeansARecordedEvent() {
        assertThatThrownBy(() -> new ScenarioEvent.ConnectionClosed(
                        new EventId("e1"), 0, NOW, ConnectionCloseReason.PEER, Optional.empty(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void requestObservedDoesNotClaimWhichRulesMatchedIt() {
        assertThat(ScenarioEvent.RequestObserved.class.getRecordComponents())
                .extracting(component -> component.getName())
                .doesNotContain("matchedRule");
    }

    @Test
    void eventsThatAreAlwaysCausedMustNameTheirCause() {
        EventId id = new EventId("e2");
        RuleId rule = new RuleId("r1");
        RequestId request = new RequestId("req-1");
        Optional<EventId> none = Optional.empty();

        assertThatThrownBy(() -> new ScenarioEvent.RuleMatched(id, 2, NOW, rule, request, "cluster", none))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("RequestObserved");
        assertThatThrownBy(() -> new ScenarioEvent.FaultApplied(
                        id, 2, NOW, rule, request, RequestPhase.BEFORE_APPLY, "return-error", none))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("RuleMatched");
        assertThatThrownBy(() -> new ScenarioEvent.ResponseWritten(id, 2, NOW, request, Optional.empty(), none))
                .isInstanceOf(IllegalArgumentException.class);
        // ConnectionClosed may or may not be tied to a cause.
        new ScenarioEvent.ConnectionClosed(id, 2, NOW, ConnectionCloseReason.PEER, Optional.empty(), none);
    }

    @Test
    void eventsThatStartAChainMustNotNameACause() {
        Optional<EventId> cause = Optional.of(new EventId("e0"));

        assertThatThrownBy(() -> new ScenarioEvent.RuleArmed(new EventId("e1"), 1, NOW, new RuleId("r1"), cause))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ScenarioEvent.RequestObserved(
                        new EventId("e1"),
                        1,
                        NOW,
                        new RequestId("req-1"),
                        studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE,
                        (short) 13,
                        1,
                        java.util.List.of(),
                        false,
                        cause))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void ruleMatchedIsCorrelatedToItsRuleAndRequestAndCause() {
        ScenarioEvent.RuleMatched matched = new ScenarioEvent.RuleMatched(
                new EventId("e2"),
                2,
                NOW,
                new RuleId("r1"),
                new RequestId("req-1"),
                "orders-0",
                Optional.of(new EventId("e1")));

        assertThat(matched.ruleId()).isEqualTo(new RuleId("r1"));
        assertThat(matched.requestId()).isEqualTo(new RequestId("req-1"));
        assertThat(matched.causedBy()).contains(new EventId("e1"));
    }

    @Test
    void anUnresolvedTopicIdIsNeverAResolvedName() {
        TopicReference resolved = new TopicReference.Resolved("orders");
        TopicReference unresolved = new TopicReference.Unresolved("0123abcd");

        assertThat(resolved).isNotEqualTo(unresolved);
        assertThat(resolved).isInstanceOf(TopicReference.Resolved.class);
        assertThat(unresolved).isInstanceOf(TopicReference.Unresolved.class);
        assertThatThrownBy(() -> new TopicReference.Resolved(" ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TopicReference.Unresolved("")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aTruncatedObservationCannotSupportAConclusionAboutTheWholePartitionSet() {
        java.util.List<PartitionReference> prefix = java.util.List.of(
                new PartitionReference(new TopicReference.Resolved("orders"), 0));
        ScenarioEvent.RequestObserved truncated = observed(prefix, true);
        ScenarioEvent.RequestObserved complete = observed(prefix, false);

        assertThat(truncated.partitions()).isEqualTo(prefix); // what was seen is still available
        assertThat(truncated.completePartitions()).isEmpty(); // but it is not "all of them"
        assertThat(complete.completePartitions()).contains(prefix);
    }

    private static ScenarioEvent.RequestObserved observed(
            java.util.List<PartitionReference> partitions, boolean truncated) {
        return new ScenarioEvent.RequestObserved(
                new EventId("e1"),
                1,
                NOW,
                new RequestId("req-1"),
                studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE,
                (short) 13,
                1,
                partitions,
                truncated,
                Optional.empty());
    }

    private static ScenarioEvent.RequestObserved withAcks(
            studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey api, java.util.OptionalInt acks) {
        return new ScenarioEvent.RequestObserved(
                new EventId("e1"), 1, NOW, new RequestId("req-1"), api, (short) 9, 1, java.util.List.of(), false,
                Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false, Optional.empty(),
                acks, Optional.empty());
    }

    @Test
    void aProduceMayReportTheAcknowledgmentModeItCarriedIncludingZeroAndMinusOne() {
        for (int acks : new int[] {-1, 0, 1}) {
            assertThat(withAcks(studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE, java.util.OptionalInt.of(acks))
                            .produceAcks())
                    .hasValue(acks);
        }
    }

    @Test
    void anEventBuiltTheOldWayReportsNoAcknowledgmentModeNotZero() {
        assertThat(observed(java.util.List.of(), false).produceAcks()).isEmpty();
        assertThat(withAcks(studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE, java.util.OptionalInt.empty())
                        .produceAcks())
                .isEmpty();
    }

    @Test
    void onlyAProduceCanCarryAnAcknowledgmentModeAndItIsA16BitValue() {
        assertThatThrownBy(() -> withAcks(studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.FETCH, java.util.OptionalInt.of(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Produce");
        assertThatThrownBy(() -> withAcks(studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE, java.util.OptionalInt.of(70_000)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void requestObservedKeepsAnImmutableCopyOfItsPartitions() {
        java.util.List<PartitionReference> partitions =
                new java.util.ArrayList<>(java.util.List.of(new PartitionReference(new TopicReference.Resolved("orders"), 0)));
        ScenarioEvent.RequestObserved observed = new ScenarioEvent.RequestObserved(
                new EventId("e1"),
                1,
                NOW,
                new RequestId("req-1"),
                studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE,
                (short) 13,
                1,
                partitions,
                false,
                Optional.empty());

        partitions.clear();

        assertThat(observed.partitions()).hasSize(1);
        assertThatThrownBy(() -> observed.partitions().clear()).isInstanceOf(UnsupportedOperationException.class);
    }
}
