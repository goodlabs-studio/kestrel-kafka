// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Attempt;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Outcome;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.PeerClose;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Retention of a withheld response across the peer's close (ADR-0015 amendment): what a delivery may claim, what a trace
 * refuses (a delivery on a terminated connection, a ResponseWritten for a response that was not written), and the capability
 * and bound a rule that asks for it needs.
 */
class ResponseDeliveryTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final ConnectionId CONN = new ConnectionId("conn-1");
    private static final HoldId HOLD = new HoldId("hold-1");
    private static final RuleId RULE = new RuleId("retain");
    private static final RequestId REQUEST = new RequestId("req-1");

    private static EventId id(long seq) {
        return new EventId("evt-" + seq);
    }

    private static ResponseDelivery written() {
        return new ResponseDelivery(Outcome.WRITTEN, Optional.empty(), Attempt.ACCEPTED, Optional.empty());
    }

    private static ResponseDelivery peerClosed(PeerClose how, Attempt attempt) {
        return new ResponseDelivery(Outcome.PEER_CLOSED, Optional.of(how), attempt,
                attempt == Attempt.FAILED ? Optional.of("closed") : Optional.empty());
    }

    private static List<ScenarioEvent> retained(ScenarioEvent... after) {
        List<ScenarioEvent> events = new ArrayList<>(List.of(
                new ScenarioEvent.RequestObserved(id(1), 1, NOW, REQUEST, KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                        Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), false, Optional.of(CONN), Optional.empty()),
                new ScenarioEvent.RuleMatched(id(2), 2, NOW, RULE, REQUEST, "cluster", Optional.of(id(1))),
                new ScenarioEvent.FaultApplied(id(3), 3, NOW, RULE, REQUEST, RequestPhase.BEFORE_SEND, "withhold-response", Optional.of(id(2))),
                new ScenarioEvent.ResponseWithheld(id(4), 4, NOW, HOLD, RULE, REQUEST, Optional.of(id(3)))));
        events.addAll(List.of(after));
        return events;
    }

    private static ScenarioEvent.ResponseReleased released(long seq, ResponseDelivery delivery) {
        return new ScenarioEvent.ResponseReleased(id(seq), seq, NOW, HOLD, REQUEST, HoldState.RELEASED, HoldCause.RELEASE_REQUESTED,
                Optional.of(id(4)), Optional.of(delivery));
    }

    private static ScenarioEvent.ResponseWritten responseWritten(long seq) {
        return new ScenarioEvent.ResponseWritten(id(seq), seq, NOW, REQUEST, Optional.empty(), Optional.empty(), OptionalInt.empty(),
                Optional.of(CONN), Optional.of(id(1)));
    }

    private static ScenarioEvent.ConnectionClosed closed(long seq) {
        return new ScenarioEvent.ConnectionClosed(id(seq), seq, NOW, ConnectionCloseReason.PEER, Optional.empty(), Optional.of(CONN),
                Optional.empty());
    }

    @Test
    void aDeliveryClaimsOnlyWhatItsOutcomeAllows() {
        assertThat(written().claimsWrite()).isTrue();
        assertThat(peerClosed(PeerClose.FIN, Attempt.ACCEPTED).claimsWrite())
                .as("an attempt the socket accepted after a close is not a delivery").isFalse();
        assertThatThrownBy(() -> new ResponseDelivery(Outcome.WRITTEN, Optional.of(PeerClose.FIN), Attempt.ACCEPTED, Optional.empty()))
                .as("never written on a connection whose close was observed first").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ResponseDelivery(Outcome.WRITTEN, Optional.empty(), Attempt.FAILED, Optional.of("closed")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ResponseDelivery(Outcome.WRITE_FAILED, Optional.empty(), Attempt.FAILED, Optional.empty()))
                .as("a failed write names the class of its error").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ResponseDelivery(Outcome.WRITE_FAILED, Optional.of(PeerClose.RST), Attempt.FAILED, Optional.of("reset")))
                .as("a peer close is PEER_CLOSED, not a failed write").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ResponseDelivery(Outcome.PEER_CLOSED, Optional.empty(), Attempt.NOT_ATTEMPTED, Optional.empty()))
                .as("a peer close says how the peer closed").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ResponseDelivery(Outcome.PEER_CLOSED, Optional.of(PeerClose.FIN), Attempt.ACCEPTED, Optional.of("closed")))
                .as("only a failed attempt has an error class").isInstanceOf(IllegalArgumentException.class);
        assertThat(peerClosed(PeerClose.RST, Attempt.NOT_ATTEMPTED).attempt()).isEqualTo(Attempt.NOT_ATTEMPTED);
    }

    @Test
    void onlyAReleasedResponseHasADeliveryAndARetentionExpiryIsADiscard() {
        assertThatThrownBy(() -> new HoldOutcome(HOLD, REQUEST, HoldState.DISCARDED, HoldCause.RETENTION_EXPIRED, Optional.of(written())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new HoldOutcome(HOLD, REQUEST, HoldState.DISCARDED, HoldCause.RETENTION_EXPIRED).delivery()).isEmpty();
        assertThatThrownBy(() -> new HoldOutcome(HOLD, REQUEST, HoldState.RELEASED, HoldCause.RETENTION_EXPIRED))
                .as("an expired retention drops the response").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ScenarioEvent.ResponseReleased(id(5), 5, NOW, HOLD, REQUEST, HoldState.DISCARDED,
                        HoldCause.CONNECTION_LOST, Optional.of(id(4)), Optional.of(written())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aWrittenDeliveryHasItsResponseAndAResponseWrittenAfterTheConnectionClosedIsRefused() {
        assertThat(EventTrace.completed(retained(responseWritten(5), released(6, written()))).request(REQUEST).orElseThrow().answered())
                .isTrue();
        assertThatThrownBy(() -> EventTrace.completed(retained(closed(5), responseWritten(6), released(7, written()))))
                .as("nothing is delivered on a terminated connection, whatever the delivery says")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("terminated connection");
    }

    @Test
    void aResponseThatWasNotWrittenIsNeverAnsweredAndAResponseWrittenForItIsRefused() {
        for (ResponseDelivery notWritten : List.of(
                peerClosed(PeerClose.FIN, Attempt.ACCEPTED), peerClosed(PeerClose.FIN, Attempt.FAILED),
                peerClosed(PeerClose.RST, Attempt.NOT_ATTEMPTED),
                new ResponseDelivery(Outcome.WRITE_FAILED, Optional.empty(), Attempt.FAILED, Optional.of("closed")))) {
            RequestView view = EventTrace.snapshot(retained(closed(5), released(6, notWritten))).request(REQUEST).orElseThrow();
            assertThat(view.neverAnswered()).as("%s: positive evidence that nothing was written", notWritten).contains(true);
            assertThatThrownBy(() -> EventTrace.completed(retained(responseWritten(5), released(6, notWritten))))
                    .as("%s: no ResponseWritten for a response that was not written", notWritten)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("no delivery is claimed");
        }
    }

    @Test
    void aRuleThatRetainsNeedsItsOwnCellAndABoundAndExcludesAReleaseBoundAndAReplacement() {
        RequestSelector selector = RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.CLUSTER));
        FaultRule rule = new FaultRule(RULE, selector, RequestPhase.BEFORE_SEND,
                RuleAction.WithholdResponse.retainingOnPeerClose(Duration.ofSeconds(5)));
        assertThat(FaultCapabilities.required(rule)).extracting(CapabilityId::value).containsExactlyInAnyOrder(
                "fault.arming", "fault.before-send.withhold.api-0.signal", "fault.before-send.withhold.api-0.survive-peer-close");
        assertThat(FaultCapabilities.required(new FaultRule(RULE, selector, RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse())))
                .as("the default policy needs no retention cell").extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.before-send.withhold.api-0.signal");

        for (Duration bad : new Duration[] {Duration.ZERO, Duration.ofNanos(10), Duration.ofMillis(-1), RuleAction.MAX_RETENTION.plusMillis(1)}) {
            assertThatThrownBy(() -> RuleAction.WithholdResponse.retainingOnPeerClose(bad)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(RuleAction.WithholdResponse.retainingOnPeerClose(RuleAction.MAX_RETENTION).retainOnPeerClose()).isPresent();
        assertThatThrownBy(() -> new RuleAction.WithholdResponse(
                        Optional.of(Duration.ofSeconds(1)), Optional.empty(), Optional.of(Duration.ofSeconds(1))))
                .as("a retained response is released on signal").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RuleAction.WithholdResponse.retainingOnPeerClose(Duration.ofSeconds(1)).replacingWith("snapshot"))
                .as("a retained response is not replaced").isInstanceOf(IllegalArgumentException.class);
    }
}
