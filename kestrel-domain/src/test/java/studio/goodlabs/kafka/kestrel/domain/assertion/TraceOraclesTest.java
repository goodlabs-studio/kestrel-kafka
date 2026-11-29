// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * The trace oracles of D7 (D7-10 order, D7-11 recovery, D7-12 negative over a complete interval). Each is a truth
 * table over a complete trace, and each that cannot decide throws {@link AssertionEvidenceException} (the run is
 * Invalid) instead of passing: a response whose errors the backend did not report is not a clean response, and a
 * truncated list of entity errors proves no absence.
 */
class TraceOraclesTest {

    private static final Instant T0 = Instant.parse("2026-11-20T10:00:00Z");
    private static final KafkaApiKey PRODUCE = KnownKafkaIds.PRODUCE;
    private static final KafkaApiKey FETCH = KnownKafkaIds.FETCH;
    private static final KafkaErrorCode NONE = KnownKafkaIds.NONE;
    private static final KafkaErrorCode TIMED_OUT = KnownKafkaIds.REQUEST_TIMED_OUT;
    private static final PartitionReference P0 = new PartitionReference(new studio.goodlabs.kafka.kestrel.domain.event.TopicReference.Resolved("t"), 0);

    /** Builds a trace one event at a time, with the timestamp and sequence the recorder would give. */
    private static final class Trace {
        private final List<ScenarioEvent> events = new ArrayList<>();

        private long next() {
            return events.size() + 1;
        }

        Trace request(String id, KafkaApiKey api, long millis) {
            long seq = next();
            events.add(new ScenarioEvent.RequestObserved(
                    new EventId("e-" + seq), seq, T0.plusMillis(millis), new RequestId(id), api, (short) 9, 0, List.of(),
                    false, Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), false, Optional.empty()));
            return this;
        }

        Trace fault(String rule, String request, long millis) {
            long seq = next();
            events.add(new ScenarioEvent.FaultApplied(
                    new EventId("e-" + seq), seq, T0.plusMillis(millis), new RuleId(rule), new RequestId(request),
                    RequestPhase.BEFORE_APPLY, "return-error", Optional.of(new EventId("e-1"))));
            return this;
        }

        /** A response that reported its errors: the top-level code, and one code per partition entity. */
        Trace response(String request, long millis, KafkaErrorCode top, KafkaErrorCode... entities) {
            return response(request, millis, top, false, entities);
        }

        Trace response(String request, long millis, KafkaErrorCode top, boolean truncated, KafkaErrorCode... entities) {
            List<ResponseErrors.EntityError> list = new ArrayList<>();
            for (KafkaErrorCode code : entities) {
                list.add(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(P0), code));
            }
            long seq = next();
            events.add(new ScenarioEvent.ResponseWritten(
                    new EventId("e-" + seq), seq, T0.plusMillis(millis), new RequestId(request), Optional.ofNullable(top),
                    Optional.of(new ResponseErrors(Optional.ofNullable(top), list, truncated)), Optional.of(new EventId("e-1"))));
            return this;
        }

        /** A response for which the backend reported no errors at all. */
        Trace unreportedResponse(String request, long millis) {
            long seq = next();
            events.add(new ScenarioEvent.ResponseWritten(
                    new EventId("e-" + seq), seq, T0.plusMillis(millis), new RequestId(request), Optional.empty(),
                    Optional.empty(), Optional.of(new EventId("e-1"))));
            return this;
        }

        Evidence evidence() {
            return new Evidence(events, Map.of(), Optional.empty());
        }
    }

    // --- recovery (D7-11) ---

    private static RecoveryOracle recovery(long withinMillis) {
        return new RecoveryOracle(new RuleId("fail"), PRODUCE, Duration.ofMillis(withinMillis));
    }

    @Test
    void aCleanResponseAfterTheFaultWithinTheDeadlineIsRecovery() {
        Trace trace = new Trace()
                .request("r1", PRODUCE, 0).fault("fail", "r1", 1).response("r1", 2, TIMED_OUT, TIMED_OUT)
                .request("r2", PRODUCE, 50).response("r2", 60, NONE, NONE);

        assertThat(recovery(100).evaluate(trace.evidence()).passed()).isTrue();
    }

    @Test
    void aCleanResponseAfterTheDeadlineIsNotRecoveryWithinIt() {
        Trace trace = new Trace()
                .request("r1", PRODUCE, 0).fault("fail", "r1", 1).response("r1", 2, TIMED_OUT, TIMED_OUT)
                .request("r2", PRODUCE, 500).response("r2", 600, NONE, NONE);

        AssertionResult result = recovery(100).evaluate(trace.evidence());

        assertThat(result.passed()).as("recovered, but after the declared bound").isFalse();
        assertThat(result.detail()).contains("after");
    }

    @Test
    void theFaultedRequestsOwnResponseIsNeverTheRecovery() {
        Trace trace = new Trace().request("r1", PRODUCE, 0).fault("fail", "r1", 1).response("r1", 2, NONE, NONE);

        assertThat(recovery(100).evaluate(trace.evidence()).passed())
                .as("the response of the very request the fault applied to proves nothing about recovery").isFalse();
    }

    @Test
    void onlyErrorsAfterTheFaultMeansNeverRecovered() {
        Trace trace = new Trace()
                .request("r1", PRODUCE, 0).fault("fail", "r1", 1).response("r1", 2, TIMED_OUT, TIMED_OUT)
                .request("r2", PRODUCE, 10).response("r2", 11, NONE, TIMED_OUT);

        AssertionResult result = recovery(100).evaluate(trace.evidence());

        assertThat(result.passed()).as("a per-partition error is not a clean response, whatever the top level says").isFalse();
    }

    @Test
    void aResponseOfAnotherApiIsNotRecoveryOfThisOne() {
        Trace trace = new Trace()
                .request("r1", PRODUCE, 0).fault("fail", "r1", 1).response("r1", 2, TIMED_OUT, TIMED_OUT)
                .request("f1", FETCH, 10).response("f1", 11, NONE, NONE);

        assertThat(recovery(100).evaluate(trace.evidence()).passed()).isFalse();
    }

    @Test
    void aFaultThatWasNeverAppliedCannotBeRecoveredFromSoTheOracleCannotDecide() {
        Trace trace = new Trace().request("r1", PRODUCE, 0).response("r1", 2, NONE, NONE);

        assertThatThrownBy(() -> recovery(100).evaluate(trace.evidence()))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("fail");
    }

    @Test
    void aResponseWhoseErrorsWereNotReportedWithinTheDeadlineIsNeitherCleanNorErrored() {
        Trace trace = new Trace()
                .request("r1", PRODUCE, 0).fault("fail", "r1", 1).response("r1", 2, TIMED_OUT, TIMED_OUT)
                .request("r2", PRODUCE, 10).unreportedResponse("r2", 11);

        assertThatThrownBy(() -> recovery(100).evaluate(trace.evidence()))
                .as("it may have been clean: absent is not the same as zero")
                .isInstanceOf(AssertionEvidenceException.class);
    }

    @Test
    void aTruncatedListOfEntityErrorsIsNeverCleanEvenWhenEveryEntityShownIsNone() {
        Trace trace = new Trace()
                .request("r1", PRODUCE, 0).fault("fail", "r1", 1).response("r1", 2, TIMED_OUT, TIMED_OUT)
                .request("r2", PRODUCE, 10).response("r2", 11, NONE, true, NONE);

        assertThatThrownBy(() -> recovery(100).evaluate(trace.evidence())).isInstanceOf(AssertionEvidenceException.class);
    }

    @Test
    void aCleanResponseWithinTheDeadlineDecidesEvenIfAnotherResponseCameLaterUnreported() {
        Trace trace = new Trace()
                .request("r1", PRODUCE, 0).fault("fail", "r1", 1).response("r1", 2, TIMED_OUT, TIMED_OUT)
                .request("r2", PRODUCE, 10).response("r2", 11, NONE, NONE)
                .request("r3", PRODUCE, 20).unreportedResponse("r3", 21);

        assertThat(recovery(100).evaluate(trace.evidence()).passed()).isTrue();
    }

    // --- never observed (D7-12) ---

    @Test
    void anApiNeverRequestedIsProvedAbsentOnACompleteTrace() {
        Trace trace = new Trace().request("r1", PRODUCE, 0).response("r1", 1, NONE, NONE);

        assertThat(new NeverObservedOracle(FETCH, Optional.empty()).evaluate(trace.evidence()).passed()).isTrue();
        assertThat(new NeverObservedOracle(PRODUCE, Optional.empty()).evaluate(trace.evidence()).passed()).isFalse();
    }

    @Test
    void anErrorCodeNeverReportedForTheApiIsProvedAbsentOnlyFromReportedErrors() {
        Trace clean = new Trace().request("r1", PRODUCE, 0).response("r1", 1, NONE, NONE);
        Trace errored = new Trace().request("r1", PRODUCE, 0).response("r1", 1, NONE, TIMED_OUT);

        assertThat(new NeverObservedOracle(PRODUCE, Optional.of(TIMED_OUT)).evaluate(clean.evidence()).passed()).isTrue();
        assertThat(new NeverObservedOracle(PRODUCE, Optional.of(TIMED_OUT)).evaluate(errored.evidence()).passed())
                .as("the code is reported for a partition, not at the top level").isFalse();
    }

    @Test
    void aResponseWithUnreportedErrorsProvesNothingAboutTheAbsenceOfAnError() {
        Trace trace = new Trace().request("r1", PRODUCE, 0).unreportedResponse("r1", 1);

        assertThatThrownBy(() -> new NeverObservedOracle(PRODUCE, Optional.of(TIMED_OUT)).evaluate(trace.evidence()))
                .isInstanceOf(AssertionEvidenceException.class);
    }

    @Test
    void aTruncatedEntityListProvesNoAbsenceButStillShowsAnErrorItContains() {
        Trace hidden = new Trace().request("r1", PRODUCE, 0).response("r1", 1, NONE, true, NONE);
        Trace shown = new Trace().request("r1", PRODUCE, 0).response("r1", 1, NONE, true, TIMED_OUT);

        assertThatThrownBy(() -> new NeverObservedOracle(PRODUCE, Optional.of(TIMED_OUT)).evaluate(hidden.evidence()))
                .isInstanceOf(AssertionEvidenceException.class);
        assertThat(new NeverObservedOracle(PRODUCE, Optional.of(TIMED_OUT)).evaluate(shown.evidence()).passed())
                .as("what is shown is enough to fail, even though the list is cut").isFalse();
    }

    // --- observed order (D7-10) ---

    @Test
    void theRequestsAreInTheDeclaredObservedOrderAsASubsequence() {
        Trace trace = new Trace().request("a", PRODUCE, 0).request("b", FETCH, 1).request("c", PRODUCE, 2);

        assertThat(new ObservedOrderOracle(List.of(PRODUCE, FETCH, PRODUCE)).evaluate(trace.evidence()).passed()).isTrue();
        assertThat(new ObservedOrderOracle(List.of(FETCH, PRODUCE)).evaluate(trace.evidence()).passed()).isTrue();
        assertThat(new ObservedOrderOracle(List.of(FETCH, FETCH)).evaluate(trace.evidence()).passed())
                .as("only one Fetch was observed").isFalse();
        assertThat(new ObservedOrderOracle(List.of(FETCH, PRODUCE, FETCH)).evaluate(trace.evidence()).passed()).isFalse();
    }

    @Test
    void anOrderNamesAtLeastOneApiAndIsNotAClaimOfCausality() {
        assertThatThrownBy(() -> new ObservedOrderOracle(List.of())).isInstanceOf(IllegalArgumentException.class);
        assertThat(new ObservedOrderOracle(List.of(PRODUCE)).name()).contains("observed order");
    }

    @Test
    void theOraclesNeedTheResponseEventsAndTheirErrorFieldsOrObservationOnly() {
        assertThat(recovery(1).requires().stream().map(CapabilityRequirement::id))
                .contains(CoreCapabilities.OBSERVATION, ObservationCapabilities.RESPONSE_WRITTEN,
                        ObservationCapabilities.RESPONSE_ERRORS);
        assertThat(new ObservedOrderOracle(List.of(PRODUCE)).requires().stream().map(CapabilityRequirement::id))
                .containsExactly(CoreCapabilities.OBSERVATION);
    }
}
