// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Which requests a rule applies to is decided on the whole request. What an observation event lists is bounded, and the bound
 * must never decide whether a fault applies; and a rule that acts on a response is never spent on a request that has none.
 * Nothing here needs Docker.
 */
class RequestSelectionTest {

    private static FaultRule rule(String id, int partition, RequestPhase phase, RuleAction action) {
        return new FaultRule(new RuleId(id),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", partition, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)), phase, action);
    }

    @Test
    void anObservationIsCutToItsBoundButTheRequestKeepsEveryPartitionForSelection() {
        RequestDecoder.Decoded decoded = RequestDecoder.decode(ProduceFrames.payload(1, 65, (short) 1));

        RequestDecoder.Produce produce = decoded.produce().orElseThrow();
        assertThat(produce.partitions()).as("what an event lists").hasSize(RequestDecoder.EVENT_LIST_BOUND);
        assertThat(produce.partitionsTruncated()).as("and says it was cut").isTrue();
        assertThat(produce.matchable()).as("what a rule selects against").hasSize(65);
        assertThat(produce.matchable().get(64).partition()).isEqualTo(64);
        assertThat(produce.partitions()).as("the cut list is a prefix").noneMatch(p -> p.partition() == 64);
    }

    @Test
    void aRuleOnThePartitionBeyondTheObservationBoundMatchesAndIsCountedOnThatPartition() {
        RuleEngine engine = new RuleEngine();
        engine.arm(rule("last", 64, RequestPhase.BEFORE_APPLY, new RuleAction.DisconnectConnection()));
        RequestDecoder.Decoded decoded = RequestDecoder.decode(ProduceFrames.payload(1, 65, (short) 1));

        List<RuleEngine.Match> matches = engine.match(decoded, 1);

        assertThat(matches).as("the request addresses partition 64 although an event lists only the first 64").hasSize(1);
        assertThat(matches.get(0).scopeKey()).isEqualTo("t-64");
    }

    @Test
    void aRuleOnAPartitionTheRequestDoesNotAddressDoesNotMatch() {
        RuleEngine engine = new RuleEngine();
        engine.arm(rule("absent", 65, RequestPhase.BEFORE_APPLY, new RuleAction.DisconnectConnection()));

        assertThat(engine.match(RequestDecoder.decode(ProduceFrames.payload(1, 65, (short) 1)), 1)).isEmpty();
    }

    @Test
    void aRuleThatActsOnAResponseIsNotSpentOnAProduceThatHasNone() {
        RuleEngine engine = new RuleEngine();
        engine.arm(rule("withhold", 0, RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));

        List<RuleEngine.Match> noResponse = engine.match(RequestDecoder.decode(ProduceFrames.payload(1, 1, (short) 0)), 1);
        List<RuleEngine.Match> answered = engine.match(RequestDecoder.decode(ProduceFrames.payload(2, 1, (short) 1)), 1);

        assertThat(noResponse).as("acks=0 has no response to withhold, so it is neither matched nor counted").isEmpty();
        assertThat(answered).as("the first request that can be answered is the rule's first occurrence").hasSize(1);
    }

    @Test
    void aRuleThatActsBeforeApplyStillSeesAProduceWithNoResponse() {
        RuleEngine engine = new RuleEngine();
        engine.arm(rule("cut", 0, RequestPhase.BEFORE_APPLY, new RuleAction.DisconnectConnection()));

        assertThat(engine.match(RequestDecoder.decode(ProduceFrames.payload(1, 1, (short) 0)), 1)).hasSize(1);
    }

    @Test
    void thePartitionsAreTheOnesTheRequestNamedInOrder() {
        RequestDecoder.Produce produce = RequestDecoder.decode(ProduceFrames.payload(1, 3, (short) 1)).produce().orElseThrow();

        assertThat(produce.matchable()).extracting(PartitionReference::partition).containsExactly(0, 1, 2);
    }
}
