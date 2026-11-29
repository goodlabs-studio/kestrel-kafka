// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

class EventTraceTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final PartitionReference P0 = new PartitionReference(new TopicReference.Resolved("t"), 0);
    private static final PartitionReference P1 = new PartitionReference(new TopicReference.Resolved("t"), 1);
    private static final KafkaApiKey FETCH = KafkaApiKey.of(1);

    private static EventId id(long seq) {
        return new EventId("evt-" + seq);
    }

    private static ScenarioEvent.RequestObserved request(
            long seq, String request, KafkaApiKey api, List<PartitionReference> partitions, boolean truncated,
            Optional<ProducerIdentity> producer, Optional<GroupMember> group) {
        return new ScenarioEvent.RequestObserved(
                id(seq), seq, NOW, new RequestId(request), api, (short) 9, 0, partitions, truncated, producer,
                Optional.empty(), group, Optional.empty());
    }

    private static ScenarioEvent.RequestObserved produce(long seq, String request, long producerId) {
        return request(seq, request, KnownKafkaIds.PRODUCE, List.of(P0), false,
                Optional.of(new ProducerIdentity(producerId, (short) 0, Optional.empty(),
                        List.of(new ProducerIdentity.ProducedBatch(P0, 0)), false)), Optional.empty());
    }

    private static ScenarioEvent.ResponseWritten response(long seq, String request, long cause, Optional<ResponseErrors> errors) {
        return new ScenarioEvent.ResponseWritten(
                id(seq), seq, NOW, new RequestId(request), Optional.empty(), errors, Optional.of(id(cause)));
    }

    private static ResponseErrors partitionErrors(short topLevel, boolean truncated, Object... partitionThenCode) {
        List<ResponseErrors.EntityError> entities = new java.util.ArrayList<>();
        for (int i = 0; i < partitionThenCode.length; i += 2) {
            entities.add(new ResponseErrors.EntityError(
                    new ResponseErrors.Entity.Partition((PartitionReference) partitionThenCode[i]),
                    KafkaErrorCode.of((Integer) partitionThenCode[i + 1])));
        }
        return new ResponseErrors(Optional.of(KafkaErrorCode.of(topLevel)), entities, truncated);
    }

    @Test
    void requestsAreRelatedToTheirOwnMatchesFaultsResponseAndClose() {
        ScenarioEvent.RuleMatched matched = new ScenarioEvent.RuleMatched(
                id(2), 2, NOW, new RuleId("r"), new RequestId("req-1"), "scope", Optional.of(id(1)));
        ScenarioEvent.FaultApplied applied = new ScenarioEvent.FaultApplied(
                id(3), 3, NOW, new RuleId("r"), new RequestId("req-1"), RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, "x", Optional.of(id(2)));
        ScenarioEvent.ConnectionClosed closed = new ScenarioEvent.ConnectionClosed(
                id(4), 4, NOW, ConnectionCloseReason.FAULT, Optional.of(new RequestId("req-1")), Optional.of(id(3)));
        EventTrace trace = EventTrace.snapshot(List.of(
                produce(1, "req-1", 7), matched, applied, closed,
                produce(5, "req-2", 7), response(6, "req-2", 5, Optional.empty())));

        RequestView first = trace.request(new RequestId("req-1")).orElseThrow();
        RequestView second = trace.request(new RequestId("req-2")).orElseThrow();

        assertThat(first.matches()).containsExactly(matched);
        assertThat(first.faults()).containsExactly(applied);
        assertThat(first.closes()).containsExactly(closed);
        assertThat(first.answered()).as("the lost acknowledgment has no response").isFalse();
        assertThat(second.answered()).isTrue();
        assertThat(second.faults()).isEmpty();
        assertThat(trace.requests()).extracting(v -> v.request().requestId().value()).containsExactly("req-1", "req-2");
        assertThat(trace.causesOf(closed)).containsExactly(applied, matched, first.request());
        assertThat(trace.effectsOf(applied)).containsExactly(closed);
        assertThat(trace.causesOf(first.request())).isEmpty();
    }

    @Test
    void aTraceThatIsNotCompleteFromSequenceOneIsRefused() {
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(produce(2, "req-1", 7))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected sequence 1");
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(produce(1, "req-1", 7), produce(3, "req-2", 7))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected sequence 2");
    }

    @Test
    void aCauseThatIsNotAnEarlierEventAndAnEventOfAnUnobservedRequestAreRefused() {
        ScenarioEvent.ResponseWritten orphan = response(2, "req-9", 1, Optional.empty());
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(produce(1, "req-1", 7), orphan)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ADR-0006 requires");

        ScenarioEvent.ResponseWritten cause = response(2, "req-1", 50, Optional.empty());
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(produce(1, "req-1", 7), cause)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not an earlier event");
    }

    @Test
    void aRequestObservedTwiceOrAnsweredTwiceIsRefused() {
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(produce(1, "req-1", 7), produce(2, "req-1", 7))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(
                        produce(1, "req-1", 7), response(2, "req-1", 1, Optional.empty()), response(3, "req-1", 1, Optional.empty()))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("two responses");
    }

    @Test
    void aFilterOnAFieldARequestDoesNotReportIsUndecidableNeverAMismatch() {
        ScenarioEvent.RequestObserved metadata = request(
                2, "req-2", KafkaApiKey.of(3), List.of(), false, Optional.empty(), Optional.empty());
        EventTrace trace = EventTrace.snapshot(List.of(produce(1, "req-1", 7), metadata));

        RequestFilter byProducer = RequestFilter.any().producerId(7);

        assertThat(trace.requests(byProducer)).extracting(v -> v.request().requestId().value()).containsExactly("req-1");
        assertThat(trace.undecidable(byProducer)).extracting(v -> v.request().requestId().value()).containsExactly("req-2");
        assertThat(trace.requests(RequestFilter.any().producerId(8))).isEmpty();
        assertThat(trace.undecidable(RequestFilter.any().producerId(8)))
                .as("a request that does not report an identity cannot be said not to be producer 8")
                .hasSize(1);
        assertThat(trace.undecidable(RequestFilter.any().api(KnownKafkaIds.PRODUCE).producerId(8)))
                .as("but one that already differs on the API is decided")
                .isEmpty();
    }

    @Test
    void aPartitionFilterIsUndecidableOnATruncatedPartitionList() {
        ScenarioEvent.RequestObserved cut = request(1, "req-1", FETCH, List.of(P0), true, Optional.empty(), Optional.empty());
        EventTrace trace = EventTrace.snapshot(List.of(cut));

        assertThat(trace.requests(RequestFilter.any().partition(P0))).hasSize(1);
        assertThat(trace.requests(RequestFilter.any().partition(P1))).isEmpty();
        assertThat(trace.undecidable(RequestFilter.any().partition(P1))).as("it may be in the part that was cut").hasSize(1);
        assertThat(trace.request(new RequestId("req-1")).orElseThrow().truncated()).isTrue();
    }

    @Test
    void groupAndFetchSessionFiltersReadWhatTheRequestCarried() {
        ScenarioEvent.RequestObserved sync = request(
                1, "req-1", KafkaApiKey.of(14), List.of(), false, Optional.empty(),
                Optional.of(new GroupMember("g", Optional.of("m-1"), Optional.of("static-1"), OptionalInt.of(3))));
        ScenarioEvent.RequestObserved join = request(
                2, "req-2", KafkaApiKey.of(11), List.of(), false, Optional.empty(),
                Optional.of(new GroupMember("g", Optional.empty(), Optional.empty(), OptionalInt.empty())));
        EventTrace trace = EventTrace.snapshot(List.of(sync, join));

        assertThat(trace.requests(RequestFilter.any().groupId("g"))).hasSize(2);
        assertThat(trace.requests(RequestFilter.any().memberId("m-1"))).hasSize(1);
        assertThat(trace.undecidable(RequestFilter.any().memberId("m-1")))
                .as("a request that carried no member id on the wire is not one of another member")
                .hasSize(1);
        assertThat(trace.requests(RequestFilter.any().instanceId("static-1"))).hasSize(1);
        assertThat(trace.requests(RequestFilter.any().fetchSessionId(5))).isEmpty();
        assertThat(trace.undecidable(RequestFilter.any().fetchSessionId(5))).hasSize(2);
    }

    @Test
    void responseFiltersFindAPartitionErrorUnderASuccessfulTopLevelCode() {
        ScenarioEvent.RequestObserved fetch = request(1, "req-1", FETCH, List.of(P0, P1), false, Optional.empty(), Optional.empty());
        ScenarioEvent.ResponseWritten written = response(2, "req-1", 1, Optional.of(partitionErrors((short) 0, false, P0, 0, P1, 6)));
        ScenarioEvent.RequestObserved bare = request(3, "req-2", FETCH, List.of(), false, Optional.empty(), Optional.empty());
        ScenarioEvent.ResponseWritten unreported = response(4, "req-2", 3, Optional.empty());
        EventTrace trace = EventTrace.snapshot(List.of(fetch, written, bare, unreported));

        ResponseFilter notLeader = ResponseFilter.any().partitionError(P1, KafkaErrorCode.of(6));

        assertThat(trace.responses(notLeader)).containsExactly(written);
        assertThat(trace.responses(ResponseFilter.any().topLevel(KafkaErrorCode.of(0)))).containsExactly(written);
        assertThat(trace.undecidableResponses(notLeader)).as("the backend reported nothing for it").containsExactly(unreported);
        assertThat(trace.responses(ResponseFilter.any().partitionError(P0, KafkaErrorCode.of(6)))).isEmpty();
    }

    @Test
    void aCutEntityListLeavesAMissingPartitionUndecidable() {
        ScenarioEvent.RequestObserved fetch = request(1, "req-1", FETCH, List.of(P0), false, Optional.empty(), Optional.empty());
        ScenarioEvent.ResponseWritten cut = response(2, "req-1", 1, Optional.of(partitionErrors((short) 0, true, P0, 0)));
        EventTrace trace = EventTrace.snapshot(List.of(fetch, cut));

        ResponseFilter forP1 = ResponseFilter.any().partitionError(P1, KafkaErrorCode.of(6));

        assertThat(trace.responses(forP1)).isEmpty();
        assertThat(trace.undecidableResponses(forP1)).containsExactly(cut);
        assertThat(trace.request(new RequestId("req-1")).orElseThrow().truncated()).isTrue();
    }

    @Test
    void threeValuedAndLetsAMismatchDecideAndUnreportedBlockAMatch() {
        assertThat(Decision.MATCHES.and(Decision.NOT_REPORTED)).isEqualTo(Decision.NOT_REPORTED);
        assertThat(Decision.NOT_REPORTED.and(Decision.DOES_NOT_MATCH)).isEqualTo(Decision.DOES_NOT_MATCH);
        assertThat(Decision.MATCHES.and(Decision.MATCHES)).isEqualTo(Decision.MATCHES);
    }

    // --- causal consistency: an earlier event is not enough, it must be the right one ---

    private static ScenarioEvent.RuleMatched matched(long seq, String rule, String request, long cause) {
        return new ScenarioEvent.RuleMatched(
                id(seq), seq, NOW, new RuleId(rule), new RequestId(request), "scope", Optional.of(id(cause)));
    }

    private static ScenarioEvent.FaultApplied applied(long seq, String rule, String request, long cause) {
        return new ScenarioEvent.FaultApplied(
                id(seq), seq, NOW, new RuleId(rule), new RequestId(request),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, "x", Optional.of(id(cause)));
    }

    @Test
    void aFaultCausedByTheMatchOfAnotherRequestIsRefused() {
        // req-1 and req-2 are both observed; the fault of req-2 names the match on req-1.
        List<ScenarioEvent> events = List.of(
                produce(1, "req-1", 7), produce(2, "req-2", 7), matched(3, "r", "req-1", 1), applied(4, "r", "req-2", 3));

        assertThatThrownBy(() -> EventTrace.snapshot(events))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("RuleMatched of rule r on request req-2");
    }

    @Test
    void aFaultCausedByTheMatchOfAnotherRuleIsRefused() {
        List<ScenarioEvent> events = List.of(produce(1, "req-1", 7), matched(2, "other", "req-1", 1), applied(3, "r", "req-1", 2));

        assertThatThrownBy(() -> EventTrace.snapshot(events))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("RuleMatched of rule r");
    }

    @Test
    void eventsWhoseCauseIsOfTheWrongKindAreRefused() {
        // A fault caused directly by the request, skipping the match.
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(produce(1, "req-1", 7), applied(2, "r", "req-1", 1))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("RuleMatched");
        // A match caused by another match.
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(
                        produce(1, "req-1", 7), matched(2, "r", "req-1", 1), matched(3, "r", "req-1", 2))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("RequestObserved");
        // A match on a request that was caused by the observation of a different request.
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(
                        produce(1, "req-1", 7), produce(2, "req-2", 7), matched(3, "r", "req-2", 1))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("request req-2");
    }

    @Test
    void aResponseCausedByTheFaultOfAnotherRequestIsRefused() {
        List<ScenarioEvent> events = List.of(
                produce(1, "req-1", 7), produce(2, "req-2", 7), matched(3, "r", "req-1", 1), applied(4, "r", "req-1", 3),
                response(5, "req-2", 4, Optional.empty()));

        assertThatThrownBy(() -> EventTrace.snapshot(events))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("request req-2");
    }

    @Test
    void aCloseTiedToARequestMustBeCausedByThatRequestsFault() {
        ScenarioEvent.ConnectionClosed wrong = new ScenarioEvent.ConnectionClosed(
                id(4), 4, NOW, ConnectionCloseReason.FAULT, Optional.of(new RequestId("req-2")), Optional.of(id(3)));
        List<ScenarioEvent> events = List.of(produce(1, "req-1", 7), matched(2, "r", "req-1", 1), applied(3, "r", "req-1", 2), wrong);

        assertThatThrownBy(() -> EventTrace.snapshot(events))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // --- an intact prefix is not a finished trace ---

    @Test
    void aSnapshotCannotSayARequestWithoutAResponseWasNeverAnswered() {
        EventTrace live = EventTrace.snapshot(List.of(produce(1, "req-1", 7)));

        assertThat(live.complete()).isFalse();
        assertThat(live.request(new RequestId("req-1")).orElseThrow().neverAnswered())
                .as("a response may still be on its way")
                .isEmpty();
    }

    @Test
    void aCompletedTraceSupportsNever() {
        EventTrace finished = EventTrace.completed(List.of(produce(1, "req-1", 7), produce(2, "req-2", 7), response(3, "req-2", 2, Optional.empty())));

        assertThat(finished.complete()).isTrue();
        assertThat(finished.request(new RequestId("req-1")).orElseThrow().neverAnswered()).contains(true);
        assertThat(finished.request(new RequestId("req-2")).orElseThrow().neverAnswered()).contains(false);
    }

    @Test
    void aFaultClosedConnectionSupportsNeverEvenInALiveSnapshot() {
        ScenarioEvent.ConnectionClosed closed = new ScenarioEvent.ConnectionClosed(
                id(4), 4, NOW, ConnectionCloseReason.FAULT, Optional.of(new RequestId("req-1")), Optional.of(id(3)));
        EventTrace live = EventTrace.snapshot(List.of(produce(1, "req-1", 7), matched(2, "r", "req-1", 1), applied(3, "r", "req-1", 2), closed));

        assertThat(live.complete()).isFalse();
        assertThat(live.request(new RequestId("req-1")).orElseThrow().neverAnswered())
                .as("its connection was closed by the fault, so no response can follow")
                .contains(true);
    }

    // --- an uncaused close cannot establish that a request was never answered ---

    @Test
    void aCloseTiedToARequestWithNoCauseIsRefusedSoItCannotEstablishNeverAnswered() {
        ScenarioEvent.ConnectionClosed uncaused = new ScenarioEvent.ConnectionClosed(
                id(2), 2, NOW, ConnectionCloseReason.PEER, Optional.of(new RequestId("req-1")), Optional.empty());

        assertThatThrownBy(() -> EventTrace.snapshot(List.of(produce(1, "req-1", 7), uncaused)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("names no FaultApplied");
        // A close that is not tied to any request is ordinary and stays valid, and proves nothing about requests.
        ScenarioEvent.ConnectionClosed unrelated = new ScenarioEvent.ConnectionClosed(
                id(2), 2, NOW, ConnectionCloseReason.PEER, Optional.empty(), Optional.empty());
        EventTrace live = EventTrace.snapshot(List.of(produce(1, "req-1", 7), unrelated));
        assertThat(live.request(new RequestId("req-1")).orElseThrow().neverAnswered()).isEmpty();
    }

    // --- group-scoped partition errors (OffsetFetch from version 8) ---

    private static ResponseErrors offsetFetch() {
        return new ResponseErrors(Optional.empty(), List.of(
                new ResponseErrors.EntityError(new ResponseErrors.Entity.Group("g1"), KafkaErrorCode.of(0)),
                new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(P0), KafkaErrorCode.of(0), Optional.of("g1")),
                new ResponseErrors.EntityError(new ResponseErrors.Entity.Group("g2"), KafkaErrorCode.of(0)),
                new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(P0), KafkaErrorCode.of(3), Optional.of("g2"))), false);
    }

    @Test
    void thePartitionOfAnotherGroupIsNeverTakenForThisGroupsOrForAnUnscopedOne() {
        ResponseErrors errors = offsetFetch();

        assertThat(errors.errorFor("g1", P0)).contains(KafkaErrorCode.of(0));
        assertThat(errors.errorFor("g2", P0)).contains(KafkaErrorCode.of(3));
        assertThat(errors.errorFor("g3", P0)).isEmpty();
        assertThat(errors.errorFor(P0)).as("it is reported only under a group").isEmpty();
        assertThat(errors.reportsUnderAGroup(P0)).isTrue();
    }

    @Test
    void aResponseFilterThatDoesNotSayWhichGroupCannotDecideOnAGroupScopedPartition() {
        ScenarioEvent.RequestObserved request = request(1, "req-1", KafkaApiKey.of(9), List.of(), false, Optional.empty(), Optional.empty());
        ScenarioEvent.ResponseWritten written = response(2, "req-1", 1, Optional.of(offsetFetch()));
        EventTrace trace = EventTrace.snapshot(List.of(request, written));

        assertThat(trace.responses(ResponseFilter.any().partitionErrorUnderGroup("g2", P0, KafkaErrorCode.of(3))))
                .containsExactly(written);
        assertThat(trace.responses(ResponseFilter.any().partitionErrorUnderGroup("g1", P0, KafkaErrorCode.of(3)))).isEmpty();
        assertThat(trace.undecidableResponses(ResponseFilter.any().partitionError(P0, KafkaErrorCode.of(3))))
                .as("which group's code is meant is not said")
                .containsExactly(written);
    }

    // --- a request whose responses could not be attributed (#71) ---

    private static ScenarioEvent.RequestObserved unattributed(long seq, String request) {
        return new ScenarioEvent.RequestObserved(
                id(seq), seq, NOW, new RequestId(request), KafkaApiKey.of(18), (short) 3, 0, List.of(), false,
                Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), true, Optional.empty());
    }

    @Test
    void aMissingResponseOfAnUnattributedRequestIsNeverEvidenceThatItWasNeverAnswered() {
        EventTrace finished = EventTrace.completed(List.of(unattributed(1, "req-1"), unattributed(2, "req-2")));

        RequestView view = finished.request(new RequestId("req-1")).orElseThrow();

        assertThat(finished.complete()).isTrue();
        assertThat(view.answered()).as("no response was invented for it").isFalse();
        assertThat(view.neverAnswered())
                .as("even on a completed trace the backend could not tell which response was its own")
                .isEmpty();
    }

    @Test
    void anAttributedRequestOnACompletedTraceStillSupportsNever() {
        ScenarioEvent.RequestObserved attributed = request(
                1, "req-1", KafkaApiKey.of(18), List.of(), false, Optional.empty(), Optional.empty());
        EventTrace finished = EventTrace.completed(List.of(attributed, unattributed(2, "req-2")));

        assertThat(finished.request(new RequestId("req-1")).orElseThrow().neverAnswered()).contains(true);
        assertThat(finished.request(new RequestId("req-2")).orElseThrow().neverAnswered()).isEmpty();
    }

    @Test
    void anUnattributedRequestIsNotAttributedAResponseOfAnother() {
        ScenarioEvent.RequestObserved other = request(
                3, "req-3", KafkaApiKey.of(18), List.of(), false, Optional.empty(), Optional.empty());
        EventTrace trace = EventTrace.snapshot(List.of(
                unattributed(1, "req-1"), unattributed(2, "req-2"), other, response(4, "req-3", 3, Optional.empty())));

        assertThat(trace.request(new RequestId("req-3")).orElseThrow().neverAnswered()).contains(false);
        assertThat(trace.request(new RequestId("req-1")).orElseThrow().response()).isEmpty();
        assertThat(trace.request(new RequestId("req-2")).orElseThrow().response()).isEmpty();
    }

    // --- contradictory attribution evidence is refused (#71 review) ---

    @Test
    void aResponseAttributedToARequestMarkedUnattributedIsRefused() {
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(
                        unattributed(1, "req-1"), response(2, "req-1", 1, Optional.empty()))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("marked responseAttributionUnknown")
                .hasMessageContaining("ResponseWritten");
    }

    @Test
    void aFaultOrACloseAttributedToARequestMarkedUnattributedIsRefused() {
        // A fault could not have been applied to a request whose connection was never attributed, and
        // the close that fault would cause is equally contradictory.
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(
                        unattributed(1, "req-1"), matched(2, "r", "req-1", 1), applied(3, "r", "req-1", 2))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("FaultApplied")
                .hasMessageContaining("marked responseAttributionUnknown");

        ScenarioEvent.ConnectionClosed closed = new ScenarioEvent.ConnectionClosed(
                id(2), 2, NOW, ConnectionCloseReason.FAULT, Optional.of(new RequestId("req-1")), Optional.of(id(1)));
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(unattributed(1, "req-1"), closed)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anUnrelatedCloseAndOtherRequestsAreUnaffectedByAnUnattributedOne() {
        ScenarioEvent.ConnectionClosed unrelated = new ScenarioEvent.ConnectionClosed(
                id(3), 3, NOW, ConnectionCloseReason.PEER, Optional.empty(), Optional.empty());
        ScenarioEvent.RequestObserved attributed = request(
                2, "req-2", KafkaApiKey.of(18), List.of(), false, Optional.empty(), Optional.empty());

        EventTrace trace = EventTrace.snapshot(List.of(unattributed(1, "req-1"), attributed, unrelated,
                response(4, "req-2", 2, Optional.empty())));

        assertThat(trace.request(new RequestId("req-2")).orElseThrow().answered()).isTrue();
        assertThat(trace.request(new RequestId("req-1")).orElseThrow().neverAnswered()).isEmpty();
    }
}
