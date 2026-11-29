// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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

    // --- A partial replay window (ADR-0006): a subscription from a rule's arming cursor starts mid-session. ---

    private static ScenarioEvent responseOf(long seq, RequestId request, long cause) {
        return new ScenarioEvent.ResponseWritten(id(seq), seq, Instant.EPOCH, request, Optional.empty(), Optional.of(id(cause)));
    }

    private static final RequestId EARLIER = new RequestId("req-0");

    private static List<ScenarioEvent> tail(List<ScenarioEvent> complete, int from) {
        return complete.subList(from, complete.size());
    }

    @Test
    void aResponseWhoseCauseIsBeforeTheWindowIsAcceptedOnlyWhenTheTraceFromTheStartEstablishesIt() {
        // req-0 was observed at 3, before the rule was armed at 5; its response was recorded after the cursor.
        List<ScenarioEvent> complete = List.of(
                observed(3, EARLIER), armed(5, A), responseOf(6, EARLIER, 3), observed(7, REQUEST), response(8, 7));
        // (sequences are not contiguous before the window here only because the test needs no events at 4)
        List<ScenarioEvent> window = tail(complete, 1);

        assertThatThrownBy(() -> ObservationAsserts.assertOrderAndCausality(window))
                .as("the window alone is not a causally complete trace")
                .isInstanceOf(AssertionError.class);
        assertThatCode(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, window)).doesNotThrowAnyException();
    }

    @Test
    void aCauseIdentifierThatNamesNoEventAnywhereIsFabricatedEvidenceNotAnExternalReference() {
        List<ScenarioEvent> complete = List.of(armed(5, A), responseOf(6, EARLIER, 3));

        assertThatThrownBy(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, complete))
                .as("event 3 exists in neither the window nor the trace before it")
                .isInstanceOf(AssertionError.class);
    }

    @Test
    void anExternalCauseOfTheWrongRequestIsRejected() {
        // The response of req-0 names the observation of req-1, which exists before the window but is another request's.
        List<ScenarioEvent> complete = List.of(observed(3, REQUEST), observed(4, EARLIER), armed(5, A), responseOf(6, EARLIER, 3));

        assertThatThrownBy(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, tail(complete, 2)))
                .isInstanceOf(AssertionError.class);
    }

    @Test
    void anExternalCauseOfTheWrongTypeIsRejected() {
        List<ScenarioEvent> complete = List.of(observed(3, EARLIER), armed(5, A), responseOf(6, EARLIER, 5));

        assertThatThrownBy(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, tail(complete, 1)))
                .isInstanceOf(AssertionError.class);
    }

    @Test
    void aMissingPredecessorOfARequestObservedOutsideTheWindowIsNotInferredFromItsAbsence() {
        // req-0's observation is missing from the trace the caller supplied: the window is not excused, whatever its position.
        List<ScenarioEvent> complete = List.of(armed(5, A), responseOf(6, EARLIER, 3));

        assertThatThrownBy(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, complete))
                .isInstanceOf(AssertionError.class);
    }

    @Test
    void aWindowThatIsNotTheTailOfTheTraceFromTheStartIsRejected() {
        List<ScenarioEvent> complete = List.of(armed(5, A), observed(6, REQUEST), response(7, 6));
        List<ScenarioEvent> notTheTail = List.of(armed(5, A), observed(6, REQUEST));

        assertThatThrownBy(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, notTheTail))
                .isInstanceOf(AssertionError.class);
    }

    @Test
    void aBoundaryOfTwoAnsweredRequestsIsNotMetByTwoResponsesToOneRequestOrByAnUnobservedOne() {
        var produce = KnownKafkaIds.PRODUCE;
        List<ScenarioEvent> duplicated = List.of(observed(1, REQUEST), response(2, 1), response(3, 1));
        List<ScenarioEvent> unobserved = List.of(observed(1, REQUEST), response(2, 1), responseOf(3, EARLIER, 9));
        List<ScenarioEvent> two = List.of(observed(1, REQUEST), observed(2, EARLIER), response(3, 1), responseOf(4, EARLIER, 2));

        org.assertj.core.api.Assertions.assertThat(ObservationAsserts.distinctAnsweredRequests(duplicated, produce)).isEqualTo(1);
        org.assertj.core.api.Assertions.assertThat(ObservationAsserts.distinctAnsweredRequests(unobserved, produce)).isEqualTo(1);
        org.assertj.core.api.Assertions.assertThat(ObservationAsserts.distinctAnsweredRequests(two, produce)).isEqualTo(2);
    }

    @Test
    void aWindowWithTheIdentitiesOfTheTraceButAnotherCauseIsRejected() {
        // The complete trace is valid. The window carries the same ids and sequences but its response names a fabricated cause.
        List<ScenarioEvent> complete = List.of(armed(5, A), observed(6, REQUEST), response(7, 6));
        List<ScenarioEvent> corrupted = List.of(armed(5, A), observed(6, REQUEST), response(7, 999));

        assertThatCode(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, complete)).doesNotThrowAnyException();
        assertThatThrownBy(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, corrupted))
                .isInstanceOf(AssertionError.class);
    }

    @Test
    void aWindowWithTheIdentitiesOfTheTraceButAnotherRequestOrPayloadIsRejected() {
        List<ScenarioEvent> complete = List.of(armed(5, A), observed(6, REQUEST), response(7, 6));
        List<ScenarioEvent> otherRequest = List.of(armed(5, A), observed(6, EARLIER), response(7, 6));

        assertThatThrownBy(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, otherRequest))
                .isInstanceOf(AssertionError.class);
    }

    @Test
    void theOrderWithinARequestIsStillCheckedAcrossTheWindowBoundary() {
        ScenarioEvent laterMatchOfTheSameRequest =
                new ScenarioEvent.RuleMatched(id(7), 7, Instant.EPOCH, A, EARLIER, "s", Optional.of(id(3)));
        List<ScenarioEvent> complete = List.of(observed(3, EARLIER), armed(5, A), responseOf(6, EARLIER, 3), laterMatchOfTheSameRequest);

        assertThatThrownBy(() -> ObservationAsserts.assertWindowWithinCausalTrace(complete, tail(complete, 1)))
                .as("nothing of a request follows its response, whichever side of the cursor its observation is on")
                .isInstanceOf(AssertionError.class);
    }
}
