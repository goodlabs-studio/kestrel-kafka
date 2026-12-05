// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/** D7-10: request and response counts of an API over the complete trace, exact, at least and at most. */
class CountOracleTest {

    private static final Instant T0 = Instant.parse("2026-11-20T10:00:00Z");

    private static List<ScenarioEvent> trace(int produceRequests, int produceResponses, int fetchRequests) {
        List<ScenarioEvent> events = new ArrayList<>();
        for (int i = 0; i < produceRequests; i++) {
            events.add(request("p" + i, KnownKafkaIds.PRODUCE, events.size() + 1));
        }
        for (int i = 0; i < fetchRequests; i++) {
            events.add(request("f" + i, KnownKafkaIds.FETCH, events.size() + 1));
        }
        for (int i = 0; i < produceResponses; i++) {
            events.add(response("p" + i, events.size() + 1));
        }
        return events;
    }

    private static ScenarioEvent request(String id, KafkaApiKey api, long seq) {
        return new ScenarioEvent.RequestObserved(new EventId("e" + seq), seq, T0, new RequestId(id), api, (short) 9, 0, List.of(), false,
                Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), false, Optional.empty());
    }

    private static ScenarioEvent response(String request, long seq) {
        return new ScenarioEvent.ResponseWritten(new EventId("e" + seq), seq, T0, new RequestId(request), Optional.empty(), Optional.empty(),
                Optional.of(new EventId("e1")));
    }

    private static AssertionResult run(CountOracle oracle, List<ScenarioEvent> trace) {
        return oracle.evaluate(new Evidence(trace, java.util.Map.of(), Optional.empty()));
    }

    @Test void allowlistRefusesUnknownApisAndUsesOnlyClosedWindow(){
        var oracle=new RequestApiAllowlistOracle("start","end",List.of(KafkaApiKey.of(3),KafkaApiKey.of(18)));
        var events=List.of(request("old",KnownKafkaIds.PRODUCE,1),request("metadata",KafkaApiKey.of(3),2),request("unknown",KafkaApiKey.of(123),3));
        assertThat(oracle.evaluate(new Evidence(events,java.util.Map.of("start",frontier(1),"end",frontier(2)),Optional.empty())).passed()).isTrue();
        assertThat(oracle.evaluate(new Evidence(events,java.util.Map.of("start",frontier(1),"end",frontier(3)),Optional.empty())).passed()).isFalse();
        assertThatThrownBy(()->oracle.evaluate(new Evidence(events,java.util.Map.of("start",frontier(1)),Optional.empty()))).isInstanceOf(AssertionEvidenceException.class);
    }

    @Test
    void requestsOfAnApiAreCountedExactlyAtLeastAndAtMostAndOtherApisAreNotCounted() {
        List<ScenarioEvent> trace = trace(3, 0, 2);

        assertThat(run(new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 3), trace).passed()).isTrue();
        assertThat(run(new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.AT_LEAST, 4), trace).passed()).isFalse();
        assertThat(run(new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.AT_MOST, 3), trace).passed()).isTrue();
        AssertionResult failed = run(new CountOracle(KnownKafkaIds.FETCH, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 3), trace);
        assertThat(failed.passed()).isFalse();
        assertThat(failed.detail()).contains("2").contains("3");
    }

    @Test
    void closedWindowCountsOnlyEventsStrictlyAfterStartThroughEndAndRejectsUnorderedEvidence() {
        var oracle = new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 2, "start", "end");
        var events = trace(4, 0, 0);
        var start = frontier(1); var end = frontier(3);
        assertThat(oracle.evaluate(new Evidence(events, java.util.Map.of("start",start,"end",end), Optional.empty())).passed()).isTrue();
        assertThatThrownBy(() -> oracle.evaluate(new Evidence(events, java.util.Map.of("start",end,"end",start), Optional.empty()))).isInstanceOf(AssertionEvidenceException.class);
        assertThatThrownBy(() -> oracle.evaluate(new Evidence(events, java.util.Map.of("start",start), Optional.empty()))).isInstanceOf(AssertionEvidenceException.class);
        assertThatThrownBy(() -> oracle.evaluate(new Evidence(events, java.util.Map.of("start",start,"end",frontier(5)), Optional.empty()))).isInstanceOf(AssertionEvidenceException.class);
    }

    private static studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot frontier(long sequence) {
        return new studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot(
                new studio.goodlabs.kafka.kestrel.domain.state.StateQuery.PartitionOffsets(java.util.Set.of(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t",0))),
                new studio.goodlabs.kafka.kestrel.domain.state.StateAnswer.Present(new studio.goodlabs.kafka.kestrel.domain.state.StateValue.PartitionOffsetsValue(java.util.Map.of(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t",0),new studio.goodlabs.kafka.kestrel.domain.state.StateValue.PartitionOffset(0,0,java.util.OptionalLong.empty())))),
                java.util.OptionalLong.of(sequence), studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee.AT_LEAST_FRONTIER, "test");
    }

    @Test
    void noneIsARealCountOverACompleteTrace() {
        assertThat(run(new CountOracle(KnownKafkaIds.FETCH, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 0), trace(2, 0, 0)).passed()).isTrue();
    }

    @Test
    void responsesAreCountedByTheApiOfTheRequestTheyAnswer() {
        List<ScenarioEvent> trace = trace(3, 2, 1);

        assertThat(run(new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.RESPONSES, Comparison.EXACTLY, 2), trace).passed()).isTrue();
        assertThat(run(new CountOracle(KnownKafkaIds.FETCH, CountOracle.Target.RESPONSES, Comparison.EXACTLY, 0), trace).passed()).isTrue();
    }

    @Test
    void aResponseToARequestTheTraceNeverObservedCannotBeAttributedAndTheCountCannotBeDecided() {
        List<ScenarioEvent> trace = new ArrayList<>(trace(1, 1, 0));
        trace.add(response("ghost", 3));

        assertThatThrownBy(() -> run(new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.RESPONSES, Comparison.EXACTLY, 1), trace))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("ghost");
    }

    @Test
    void theOracleRequiresObservationAndForResponsesTheResponseEventAndHasANameThatSaysWhatItCounts() {
        CountOracle requests = new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.AT_LEAST, 2);
        CountOracle responses = new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.RESPONSES, Comparison.AT_LEAST, 2);

        assertThat(requests.requires()).extracting(r -> r.id().value()).contains("observation.events", "observation.event.request-observed")
                .doesNotContain("observation.event.response-written");
        assertThat(responses.requires()).extracting(r -> r.id().value()).contains("observation.event.response-written");
        assertThat(requests.name()).contains("request").contains("API 0").contains("2");
        assertThat(responses.name()).contains("response");
        assertThatThrownBy(() -> new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.EXACTLY, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
