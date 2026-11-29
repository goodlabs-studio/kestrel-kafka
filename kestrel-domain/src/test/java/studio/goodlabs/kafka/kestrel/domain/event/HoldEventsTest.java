// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * The hold events (ADR-0006 amendment, ADR-0015 section 3a): a request held before apply reaches exactly one
 * terminal resolution, a withheld response one release or drop, each caused by what established it. The trace
 * refuses what contradicts that, and a discarded request is positively known never to have been answered.
 */
class HoldEventsTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final ConnectionId CONN = new ConnectionId("conn-1");
    private static final HoldId HOLD = new HoldId("hold-1");
    private static final RuleId RULE = new RuleId("hold");
    private static final RequestId REQUEST = new RequestId("req-1");

    private static EventId id(long seq) {
        return new EventId("evt-" + seq);
    }

    private static ScenarioEvent.RequestObserved observed(long seq, String request, Optional<ConnectionId> conn) {
        return new ScenarioEvent.RequestObserved(
                id(seq), seq, NOW, new RequestId(request), KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), false, conn, Optional.empty());
    }

    private static ScenarioEvent.RuleMatched matched(long seq, long cause) {
        return new ScenarioEvent.RuleMatched(id(seq), seq, NOW, RULE, REQUEST, "cluster", Optional.of(id(cause)));
    }

    private static ScenarioEvent.FaultApplied applied(long seq, long cause, RequestPhase phase, String kind) {
        return new ScenarioEvent.FaultApplied(id(seq), seq, NOW, RULE, REQUEST, phase, kind, Optional.of(id(cause)));
    }

    private static ScenarioEvent.RequestHoldResolved resolved(
            long seq, long cause, HoldState state, HoldCause why, ConnectionId conn) {
        return new ScenarioEvent.RequestHoldResolved(
                id(seq), seq, NOW, HOLD, RULE, REQUEST, conn, state, why, Optional.of(id(cause)));
    }

    private static ScenarioEvent.ResponseWithheld withheld(long seq, long cause) {
        return new ScenarioEvent.ResponseWithheld(id(seq), seq, NOW, HOLD, RULE, REQUEST, Optional.of(id(cause)));
    }

    private static ScenarioEvent.ResponseReleased released(long seq, long cause, HoldState state, HoldCause why) {
        return new ScenarioEvent.ResponseReleased(id(seq), seq, NOW, HOLD, REQUEST, state, why, Optional.of(id(cause)));
    }

    private static ScenarioEvent.ResponseWritten written(long seq, long cause) {
        return new ScenarioEvent.ResponseWritten(
                id(seq), seq, NOW, REQUEST, Optional.empty(), Optional.empty(), OptionalInt.empty(),
                Optional.of(CONN), Optional.of(id(cause)));
    }

    private static List<ScenarioEvent> heldRequest(ScenarioEvent... after) {
        List<ScenarioEvent> events = new java.util.ArrayList<>(List.of(
                observed(1, "req-1", Optional.of(CONN)),
                matched(2, 1),
                applied(3, 2, RequestPhase.BEFORE_APPLY, "hold-request")));
        events.addAll(List.of(after));
        return events;
    }

    @Test
    void aHoldIdIsOpaqueAndNeverBlank() {
        assertThatThrownBy(() -> new HoldId(" ")).isInstanceOf(IllegalArgumentException.class);
        assertThat(HOLD.toString()).isEqualTo("hold-1");
    }

    @Test
    void aReleaseIsOnlyEverRequestedAndADiscardIsOnlyEverALossOrAClose() {
        assertThat(new HoldOutcome(HOLD, REQUEST, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED).state())
                .isEqualTo(HoldState.RELEASED);
        assertThat(new HoldOutcome(HOLD, REQUEST, HoldState.DISCARDED, HoldCause.CONNECTION_LOST).cause())
                .isEqualTo(HoldCause.CONNECTION_LOST);
        assertThat(new HoldOutcome(HOLD, REQUEST, HoldState.DISCARDED, HoldCause.SESSION_CLOSED).cause())
                .isEqualTo(HoldCause.SESSION_CLOSED);
        assertThatThrownBy(() -> new HoldOutcome(HOLD, REQUEST, HoldState.RELEASED, HoldCause.CONNECTION_LOST))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new HoldOutcome(HOLD, REQUEST, HoldState.DISCARDED, HoldCause.RELEASE_REQUESTED))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new HoldOutcome(HOLD, REQUEST, HoldState.RELEASED, HoldCause.BOUND_EXPIRED).state())
                .as("an expired bound is a release").isEqualTo(HoldState.RELEASED);
        assertThatThrownBy(() -> new HoldOutcome(HOLD, REQUEST, HoldState.DISCARDED, HoldCause.BOUND_EXPIRED))
                .as("an expired bound never discards").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> resolved(4, 3, HoldState.RELEASED, HoldCause.SESSION_CLOSED, CONN))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void eachHoldEventNamesWhatCausedIt() {
        assertThatThrownBy(() -> new ScenarioEvent.RequestHoldResolved(
                        id(4), 4, NOW, HOLD, RULE, REQUEST, CONN, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED,
                        Optional.empty()))
                .hasMessageContaining("FaultApplied");
        assertThatThrownBy(() -> new ScenarioEvent.ResponseWithheld(id(4), 4, NOW, HOLD, RULE, REQUEST, Optional.empty()))
                .hasMessageContaining("FaultApplied");
        assertThatThrownBy(() -> new ScenarioEvent.ResponseReleased(
                        id(5), 5, NOW, HOLD, REQUEST, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED, Optional.empty()))
                .hasMessageContaining("ResponseWithheld");
    }

    @Test
    void aReleasedHoldIsFollowedByItsResponseAndIsNotNeverAnswered() {
        EventTrace trace = EventTrace.completed(heldRequest(
                resolved(4, 3, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED, CONN), written(5, 1)));

        RequestView view = trace.request(REQUEST).orElseThrow();
        assertThat(view.holdResolution()).hasValueSatisfying(r -> assertThat(r.state()).isEqualTo(HoldState.RELEASED));
        assertThat(view.neverAnswered()).contains(false);
        assertThat(trace.effectsOf(trace.events().get(2))).hasSize(1);
    }

    @Test
    void aDiscardedHoldIsPositiveEvidenceThatTheRequestWasNeverAnsweredEvenInALivePrefix() {
        List<ScenarioEvent> events = heldRequest(resolved(4, 3, HoldState.DISCARDED, HoldCause.CONNECTION_LOST, CONN));

        RequestView live = EventTrace.snapshot(events).request(REQUEST).orElseThrow();

        assertThat(live.traceComplete()).isFalse();
        assertThat(live.neverAnswered())
                .as("the discard is the positive evidence; a live prefix could not otherwise say never")
                .contains(true);
        assertThat(EventTrace.snapshot(heldRequest()).request(REQUEST).orElseThrow().neverAnswered())
                .as("a request merely held, in a live prefix, may still be answered")
                .isEmpty();
    }

    @Test
    void aTraceWithAResponseAfterADiscardIsRefused() {
        assertThatThrownBy(() -> EventTrace.completed(heldRequest(
                        resolved(4, 3, HoldState.DISCARDED, HoldCause.CONNECTION_LOST, CONN), written(5, 1))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discarded");
    }

    @Test
    void aTraceWithTwoResolutionsOfOneHoldIsRefused() {
        assertThatThrownBy(() -> EventTrace.completed(heldRequest(
                        resolved(4, 3, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED, CONN),
                        resolved(5, 3, HoldState.DISCARDED, HoldCause.CONNECTION_LOST, CONN))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("resolved twice");
    }

    @Test
    void aResolutionMustBeCausedByTheFaultOfItsOwnRequestAndRuleAndNameItsOwnConnection() {
        assertThatThrownBy(() -> EventTrace.completed(heldRequest(
                        resolved(4, 2, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED, CONN))))
                .as("caused by the match, not by the FaultApplied")
                .hasMessageContaining("FaultApplied");
        assertThatThrownBy(() -> EventTrace.completed(heldRequest(
                        resolved(4, 3, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED, new ConnectionId("conn-9")))))
                .as("the connection of the request's immutable binding")
                .hasMessageContaining("bound to connection");
    }

    @Test
    void aWithheldResponseIsReleasedOnceAndTheDropOfOneIsPositiveEvidenceOfNoAnswer() {
        List<ScenarioEvent> head = new java.util.ArrayList<>(List.of(
                observed(1, "req-1", Optional.of(CONN)),
                matched(2, 1),
                applied(3, 2, RequestPhase.BEFORE_SEND, "withhold-response"),
                withheld(4, 3)));

        List<ScenarioEvent> releasedThenWritten = new java.util.ArrayList<>(head);
        releasedThenWritten.add(released(5, 4, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED));
        releasedThenWritten.add(written(6, 1));
        assertThat(EventTrace.completed(releasedThenWritten).request(REQUEST).orElseThrow().released())
                .hasValueSatisfying(r -> assertThat(r.state()).isEqualTo(HoldState.RELEASED));

        List<ScenarioEvent> dropped = new java.util.ArrayList<>(head);
        dropped.add(released(5, 4, HoldState.DISCARDED, HoldCause.CONNECTION_LOST));
        RequestView view = EventTrace.snapshot(dropped).request(REQUEST).orElseThrow();
        assertThat(view.withheld()).isPresent();
        assertThat(view.neverAnswered()).as("a dropped response is positive evidence").contains(true);

        List<ScenarioEvent> twice = new java.util.ArrayList<>(dropped);
        twice.add(released(6, 4, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED));
        assertThatThrownBy(() -> EventTrace.completed(twice))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("resolved twice");

        List<ScenarioEvent> wrongCause = new java.util.ArrayList<>(head);
        wrongCause.add(released(5, 3, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED));
        assertThatThrownBy(() -> EventTrace.completed(wrongCause))
                .hasMessageContaining("ResponseWithheld");
    }
}
