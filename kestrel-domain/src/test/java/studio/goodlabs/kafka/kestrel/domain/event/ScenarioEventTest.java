package studio.goodlabs.kafka.kestrel.domain.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
