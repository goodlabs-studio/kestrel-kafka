package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** The ordering and causality checks accept every valid trace and reject each invalid relationship. */
class ObservationAssertsTest {

    private static final RequestId REQUEST = new RequestId("req-1");
    private static final RuleId A = new RuleId("rule-a");
    private static final RuleId B = new RuleId("rule-b");

    private static EventId id(long sequence) {
        return new EventId("e" + sequence);
    }

    private static ScenarioEvent armed(long seq, RuleId rule) {
        return new ScenarioEvent.RuleArmed(id(seq), seq, Instant.EPOCH, rule, Optional.empty());
    }

    private static ScenarioEvent observed(long seq, RequestId request) {
        return new ScenarioEvent.RequestObserved(
                id(seq), seq, Instant.EPOCH, request, KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false, Optional.empty());
    }

    private static ScenarioEvent matched(long seq, RuleId rule, long cause) {
        return new ScenarioEvent.RuleMatched(id(seq), seq, Instant.EPOCH, rule, REQUEST, "s", Optional.of(id(cause)));
    }

    private static ScenarioEvent applied(long seq, RuleId rule, long cause) {
        return new ScenarioEvent.FaultApplied(
                id(seq), seq, Instant.EPOCH, rule, REQUEST, RequestPhase.BEFORE_APPLY, "ReturnError", Optional.of(id(cause)));
    }

    private static ScenarioEvent response(long seq, long cause) {
        return new ScenarioEvent.ResponseWritten(id(seq), seq, Instant.EPOCH, REQUEST, Optional.empty(), Optional.of(id(cause)));
    }

    private static ScenarioEvent closed(long seq, ConnectionCloseReason reason, Optional<Long> cause) {
        return new ScenarioEvent.ConnectionClosed(
                id(seq), seq, Instant.EPOCH, reason, Optional.of(REQUEST), cause.map(ObservationAssertsTest::id));
    }

    @Test
    void severalRulesMatchingOneRequestMayInterleaveMatchesAndFaults() {
        // rule B is matched after rule A's fault was applied: each event follows its own cause.
        List<ScenarioEvent> events = List.of(
                observed(1, REQUEST), matched(2, A, 1), applied(3, A, 2), matched(4, B, 1), applied(5, B, 4), response(6, 5));

        assertThatCode(() -> ObservationAsserts.assertOrderAndCausality(events)).doesNotThrowAnyException();
    }

    @Test
    void aFaultThatPrecedesItsOwnMatchIsRejected() {
        List<ScenarioEvent> events = List.of(observed(1, REQUEST), applied(2, A, 3), matched(3, A, 1));

        assertThatThrownBy(() -> ObservationAsserts.assertOrderAndCausality(events)).isInstanceOf(AssertionError.class);
    }

    @Test
    void aFaultCausedByTheMatchOfAnotherRuleIsRejected() {
        List<ScenarioEvent> events = List.of(observed(1, REQUEST), matched(2, A, 1), applied(3, B, 2));

        assertThatThrownBy(() -> ObservationAsserts.assertOrderAndCausality(events)).isInstanceOf(AssertionError.class);
    }

    @Test
    void aResponseCausedByAnArmedRuleIsRejected() {
        List<ScenarioEvent> events = List.of(armed(1, A), observed(2, REQUEST), response(3, 1));

        assertThatThrownBy(() -> ObservationAsserts.assertOrderAndCausality(events)).isInstanceOf(AssertionError.class);
    }

    @Test
    void aResponseCausedByItsRequestOrByItsFaultIsAccepted() {
        assertThatCode(() -> ObservationAsserts.assertOrderAndCausality(List.of(observed(1, REQUEST), response(2, 1))))
                .doesNotThrowAnyException();
        assertThatCode(() -> ObservationAsserts.assertOrderAndCausality(
                        List.of(observed(1, REQUEST), matched(2, A, 1), applied(3, A, 2), response(4, 3))))
                .doesNotThrowAnyException();
    }

    @Test
    void aResponseWithNoErrorIsAccepted() {
        // The error is optional metadata; absence is not a violation.
        assertThat(((ScenarioEvent.ResponseWritten) response(2, 1)).error()).isEmpty();
        assertThatCode(() -> ObservationAsserts.assertOrderAndCausality(List.of(observed(1, REQUEST), response(2, 1))))
                .doesNotThrowAnyException();
    }

    @Test
    void aFaultInducedCloseMustNameTheFaultThatClosedIt() {
        List<ScenarioEvent> unnamed = List.of(
                observed(1, REQUEST), matched(2, A, 1), applied(3, A, 2), closed(4, ConnectionCloseReason.FAULT, Optional.empty()));
        List<ScenarioEvent> named = List.of(
                observed(1, REQUEST), matched(2, A, 1), applied(3, A, 2), closed(4, ConnectionCloseReason.FAULT, Optional.of(3L)));
        List<ScenarioEvent> namedWrongType = List.of(
                observed(1, REQUEST), matched(2, A, 1), applied(3, A, 2), closed(4, ConnectionCloseReason.FAULT, Optional.of(2L)));

        assertThatThrownBy(() -> ObservationAsserts.assertOrderAndCausality(unnamed)).isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> ObservationAsserts.assertOrderAndCausality(namedWrongType)).isInstanceOf(AssertionError.class);
        assertThatCode(() -> ObservationAsserts.assertOrderAndCausality(named)).doesNotThrowAnyException();
    }

    @Test
    void aClientCloseNeedsNoCause() {
        assertThatCode(() -> ObservationAsserts.assertOrderAndCausality(
                        List.of(observed(1, REQUEST), closed(2, ConnectionCloseReason.PEER, Optional.empty()))))
                .doesNotThrowAnyException();
    }

    @Test
    void nothingOfARequestMayFollowItsResponse() {
        List<ScenarioEvent> events = List.of(observed(1, REQUEST), response(2, 1), matched(3, A, 1));

        assertThatThrownBy(() -> ObservationAsserts.assertOrderAndCausality(events)).isInstanceOf(AssertionError.class);
    }

    @Test
    void aRequestsObservationComesBeforeTheRestOfIt() {
        List<ScenarioEvent> events = List.of(matched(2, A, 1), observed(1, REQUEST));

        assertThatThrownBy(() -> ObservationAsserts.assertOrderAndCausality(events)).isInstanceOf(AssertionError.class);
    }
}
