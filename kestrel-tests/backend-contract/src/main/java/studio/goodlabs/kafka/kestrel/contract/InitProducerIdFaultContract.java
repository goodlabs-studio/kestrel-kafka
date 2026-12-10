// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * The Java producer's recovery from the InitProducerId faults a backend advertises (API 22, D3-08). That a backend answers
 * {@code fault.before-apply.error.api-22.code-N} with exactly that code is the protocol contract of {@link RawErrorCodeContract}
 * (the encoded answer, the correlation id, a response that names no producer, one application, the attributable trace); the cell is advertised
 * on that proof. What a client does with the answer is the client's own behaviour and is proven here, for an unmodified Java
 * producer (kafka-clients 3.9.2) that asks for its producer id on its first send, with ordinary traffic from {@link InitProducerIdTraffic}:
 *
 * <ul>
 *   <li>a retriable code (15, 51) is retried by the client, which gets its producer id and the record is acknowledged;
 *   <li>an authorization code (31, 53) is not retried: the client abandons the initialisation, fails only the batches it holds at
 *       that moment, and asks for a producer id again. So its outcome is a function of one precondition, the order of two events
 *       on the client:
 *       <ul>
 *         <li>the record is appended after the client handled the answer: the application is not told, the client asks again and
 *             the record is acknowledged. Driven deterministically here: the application thread is held in {@code send} until the
 *             trace records the client's second InitProducerId (evidence, not a delay), and neither the error nor a timeout is
 *             accepted as the outcome;
 *         <li>the record is buffered before the answer is handled: the application is told the code. Not driven here: it needs the
 *             answer to be delayed while it carries the error, and a hold does not compose with an error rule (a request hold or
 *             a response withhold armed beside an error rule on the same request either wins or is never applied, verified for
 *             both arming orders on kfake), while the hold that answers with an error is advertised for Produce and OffsetCommit
 *             only. A backend that holds an InitProducerId and answers it with an error on release can drive it.
 *       </ul>
 *       The client's ordinary outcome is whichever of the two happens first and is deliberately not asserted.
 * </ul>
 *
 * <p>An InitProducerId rule is selected by API and occurrence, counted across the cluster; a rule whose occurrence is never reached
 * is never matched and applies nothing. A cell the backend does not advertise is refused with {@link BackendError.CapabilityMissing}
 * naming exactly the ids it lacks, never armed and ignored.
 */
public interface InitProducerIdFaultContract extends ObservationFixture {

    KafkaApiKey INITPID_API = KafkaApiKey.of(22);

    /** The errors a Kafka client retries by itself when it initialises its producer id: it asks again. */
    Set<Integer> INITPID_RETRIED = Set.of(15, 51);

    /** The errors the Java producer does not retry: it abandons the initialisation and re-initialises (Sender.shouldHandleAuthorizationError). */
    Set<Integer> INITPID_AUTHORIZATION = Set.of(31, 53);

    Pattern INITPID_ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-22\\.code-(neg)?(\\d+)");

    /** How a backend's test class makes the backend handle InitProducerId: an unmodified client asking for end offsets. */
    interface InitProducerIdTraffic {

        long lastRecordedSequence(ClusterSession session);

        /**
         * A new idempotent producer, which asks for its producer id on its first send, sends one record to
         * {@code contract-topic} and waits. A retriable error is retried by the client; the outcome of an authorization error depends on
         * when the record is appended, see {@link #initializeWithRecordAppendedAfter}.
         */
        Initialized initialize(ClusterSession session);

        /**
         * As {@link #initialize}, and {@code beforeAppend} runs on the calling thread inside {@code send}, before the record is appended.
         */
        default Initialized initializeWithRecordAppendedAfter(ClusterSession session, Runnable beforeAppend) {
            throw new UnsupportedOperationException("this traffic cannot hold its record before it is appended");
        }
    }

    /** What the client was told: it got its offset, or the Kafka error it surfaced. */
    record Initialized(boolean ok, OptionalInt errorCode) {
        public static Initialized succeeded() {
            return new Initialized(true, OptionalInt.empty());
        }

        public static Initialized error(int code) {
            return new Initialized(false, OptionalInt.of(code));
        }
    }

    default Optional<InitProducerIdTraffic> initProducerIdTraffic() {
        return Optional.empty();
    }

    private InitProducerIdTraffic requireInitProducerIdTraffic() {
        return initProducerIdTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a InitProducerId fault but its test class supplies no InitProducerIdTraffic to prove it"));
    }

    private List<Integer> initProducerIdCodes() {
        List<Integer> codes = new ArrayList<>();
        createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(id -> {
                    Matcher m = INITPID_ERROR.matcher(id);
                    if (m.matches() && m.group(1).equals("before-apply")) {
                        codes.add((m.group(2) == null ? 1 : -1) * Integer.parseInt(m.group(3)));
                    }
                });
        return codes;
    }

    private static FaultRule failing(String id, int nth, int code, RequestPhase phase) {
        return new FaultRule(
                new RuleId(id),
                new RequestSelector(INITPID_API, Optional.empty(), Optional.empty(), Optional.empty(),
                        new Occurrence(nth, OccurrenceScope.CLUSTER)),
                phase,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    private ObservationProbe armAndWatch(ClusterSession session, FaultRule rule) {
        ArmedRule armed = session.faults().arm(rule);
        return ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
    }

    private List<ScenarioEvent> settled(InitProducerIdTraffic traffic, ClusterSession session, ObservationProbe probe) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout()))
                .as("the trace is delivered up to the last event of the traffic (%d); subscription error: %s; delivered so far: %d events",
                        boundary, probe.error(), probe.events().size())
                .isTrue();
        return probe.events();
    }

    private static String describe(List<ScenarioEvent> trace) {
        long asked = initProducerIdRequests(trace);
        long matched = trace.stream().filter(e -> e instanceof ScenarioEvent.RuleMatched).count();
        long applied = trace.stream().filter(e -> e instanceof ScenarioEvent.FaultApplied).count();
        return "the backend recorded %d InitProducerId requests, %d rule matches and %d applied faults".formatted(asked, matched, applied);
    }

    /**
     * The first InitProducerId the client sent after the answer carrying {@code code} was written for the faulted request: the start of
     * its recovery from that answer. A request that follows a timeout or a lost connection is not it: there is no such answer, or a
     * ConnectionClosed lies between.
     */
    private static Optional<ScenarioEvent.RequestObserved> recoveryRequest(List<ScenarioEvent> trace, FaultRule rule, int code) {
        Optional<ScenarioEvent.FaultApplied> fault = trace.stream()
                .filter(e -> e instanceof ScenarioEvent.FaultApplied f && f.ruleId().equals(rule.id()))
                .map(e -> (ScenarioEvent.FaultApplied) e).findFirst();
        if (fault.isEmpty()) {
            return Optional.empty();
        }
        Optional<ScenarioEvent.ResponseWritten> answer = trace.stream()
                .filter(e -> e instanceof ScenarioEvent.ResponseWritten w
                        && w.requestId().equals(fault.get().requestId()) && w.error().equals(Optional.of(KafkaErrorCode.of(code))))
                .map(e -> (ScenarioEvent.ResponseWritten) e).findFirst();
        if (answer.isEmpty()) {
            return Optional.empty();
        }
        return trace.stream()
                .filter(e -> e instanceof ScenarioEvent.RequestObserved r
                        && r.api().equals(KnownKafkaIds.INIT_PRODUCER_ID) && r.sequence() > answer.get().sequence())
                .map(e -> (ScenarioEvent.RequestObserved) e).findFirst();
    }

    /**
     * What the contract controls about the client's recovery, and no more than that: the rule faulted the first request once and the
     * answer carrying the code was written for it; the client's next InitProducerId came after that write with no connection lost in
     * between (so it is the recovery from the answer, not from a timeout or a lost connection); and every InitProducerId after the faulted
     * one was answered without an error. How many requests that takes is the client's, so it is not counted.
     */
    private static void assertRecoveredAfterTheAnswer(String id, FaultRule rule, int code, List<ScenarioEvent> trace, String backendSaw) {
        ScenarioEvent.RequestObserved next = recoveryRequest(trace, rule, code).orElseThrow(() -> new AssertionError(
                "%s: no InitProducerId followed the written answer carrying the code; %s".formatted(id, backendSaw)));
        ScenarioEvent.FaultApplied fault = trace.stream()
                .filter(e -> e instanceof ScenarioEvent.FaultApplied f && f.ruleId().equals(rule.id()))
                .map(e -> (ScenarioEvent.FaultApplied) e).findFirst().orElseThrow();
        long answerSequence = trace.stream()
                .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(fault.requestId()))
                .mapToLong(ScenarioEvent::sequence).findFirst().orElseThrow();
        assertThat(trace)
                .as("%s: no connection was lost between the answer and the client's next InitProducerId; %s", id, backendSaw)
                .noneMatch(e -> e instanceof ScenarioEvent.ConnectionClosed && e.sequence() > answerSequence && e.sequence() < next.sequence());
        List<ScenarioEvent.RequestObserved> later = trace.stream()
                .filter(e -> e instanceof ScenarioEvent.RequestObserved r
                        && r.api().equals(KnownKafkaIds.INIT_PRODUCER_ID) && r.sequence() > answerSequence)
                .map(e -> (ScenarioEvent.RequestObserved) e).toList();
        for (ScenarioEvent.RequestObserved request : later) {
            assertThat(trace)
                    .as("%s: the InitProducerId %s after the faulted one is answered without an error; %s", id, request.requestId(), backendSaw)
                    .anyMatch(e -> e instanceof ScenarioEvent.ResponseWritten w
                            && w.requestId().equals(request.requestId()) && w.error().isEmpty());
        }
    }
    private static long initProducerIdRequests(List<ScenarioEvent> trace) {
        return trace.stream()
                .filter(e -> e instanceof ScenarioEvent.RequestObserved r && r.api().equals(KnownKafkaIds.INIT_PRODUCER_ID))
                .count();
    }

    /** The backend side every scenario shares: the rule fired once, on one InitProducerId request, matched once and nowhere else. */
    private void assertFiredOnceOnAnInitProducerId(ClusterSession session, String id, FaultRule rule, List<ScenarioEvent> trace) {
        List<ScenarioEvent.FaultApplied> applied = trace.stream()
                .filter(e -> e instanceof ScenarioEvent.FaultApplied f && f.ruleId().equals(rule.id()))
                .map(e -> (ScenarioEvent.FaultApplied) e)
                .toList();
        assertThat(applied).as("%s: the rule fires once", id).hasSize(1);
        ScenarioEvent.FaultApplied fault = applied.get(0);
        assertThat(fault.phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
        assertThat(trace)
                .as("%s: matched once, on the request it was applied to", id)
                .filteredOn(e -> e instanceof ScenarioEvent.RuleMatched m && m.ruleId().equals(rule.id()))
                .hasSize(1)
                .allMatch(e -> ((ScenarioEvent.RuleMatched) e).requestId().equals(fault.requestId()));
        assertThat(trace)
                .as("%s: the faulted request is a InitProducerId", id)
                .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                        && r.requestId().equals(fault.requestId())
                        && r.api().equals(KnownKafkaIds.INIT_PRODUCER_ID));
        ObservationAsserts.assertCausalityOfWindow(session, trace);
    }

    @Test
    default void everyRetriableInitProducerIdErrorIsRetriedByTheJavaProducerAndTheRecordIsAcknowledged() {
        List<Integer> codes = initProducerIdCodes().stream().filter(INITPID_RETRIED::contains).toList();
        Assumptions.assumeFalse(codes.isEmpty(), "no retriable InitProducerId error is advertised");
        requireObservation();
        requireArming();
        InitProducerIdTraffic traffic = requireInitProducerIdTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-22.code-" + code;
            FaultRule rule = failing("initpid-" + code, 1, code, RequestPhase.BEFORE_APPLY);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability", id).contains(id);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = armAndWatch(session, rule);

                Initialized outcome = traffic.initialize(session);

                // The trace is read before the client's outcome is judged, so a failure of that outcome reports what the
                // backend did: whether the rule matched, whether it applied, and how often the client asked.
                List<ScenarioEvent> trace = settled(traffic, session, probe);
                String backendSaw = describe(trace);
                assertFiredOnceOnAnInitProducerId(session, id, rule, trace);
                assertThat(outcome.ok()).as("%s: the client retries a retriable error by itself and is answered; %s", id, backendSaw).isTrue();
                assertRecoveredAfterTheAnswer(id, rule, code, trace, backendSaw);

                assertThat(traffic.initialize(session).ok()).as("%s: the rule fired once, so the next request is answered", id).isTrue();
            }
        }
    }

    @Test
    default void anAuthorizationErrorIsNotToldToARecordTheJavaProducerAppendedAfterItHandledTheAnswer() {
        List<Integer> codes = initProducerIdCodes().stream().filter(INITPID_AUTHORIZATION::contains).toList();
        Assumptions.assumeFalse(codes.isEmpty(), "no authorization InitProducerId error is advertised");
        requireObservation();
        requireArming();
        InitProducerIdTraffic traffic = requireInitProducerIdTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-22.code-" + code;
            FaultRule rule = failing("initpid-" + code, 1, code, RequestPhase.BEFORE_APPLY);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = armAndWatch(session, rule);

                // The application thread waits in send() until the trace records, after the written answer carrying the code, a new
                // InitProducerId of the client: it handled the answer (and failed the batches it held, none) before it asked again.
                // Evidence, not a delay.
                Initialized outcome = traffic.initializeWithRecordAppendedAfter(session, () ->
                        assertThat(probe.awaitMatching(events -> recoveryRequest(events, rule, code).isPresent(), observationTimeout()))
                                .as("%s: the client asked for its producer id again after the answer carrying the code was written", id).isTrue());

                List<ScenarioEvent> trace = settled(traffic, session, probe);
                String backendSaw = describe(trace);
                assertFiredOnceOnAnInitProducerId(session, id, rule, trace);
                assertThat(outcome.errorCode())
                        .as("%s: a record appended after the answer was handled is not failed with it; %s", id, backendSaw).isEmpty();
                assertThat(outcome.ok()).as("%s: the client re-initialised and the record is acknowledged; %s", id, backendSaw).isTrue();
                assertRecoveredAfterTheAnswer(id, rule, code, trace, backendSaw);
            }
        }
    }

    @Test
    default void anInitProducerIdRuleWhoseOccurrenceIsNeverReachedIsNeverMatched() {
        List<Integer> codes = initProducerIdCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no InitProducerId error is advertised");
        requireObservation();
        requireArming();
        InitProducerIdTraffic traffic = requireInitProducerIdTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = armAndWatch(session, failing("never", 1000, codes.get(0), RequestPhase.BEFORE_APPLY));

            assertThat(traffic.initialize(session).ok()).isTrue();
            // A backend retains a bounded number of events: keep the subscriber current between producers.
            settled(traffic, session, probe);
            assertThat(traffic.initialize(session).ok()).isTrue();

            assertThat(settled(traffic, session, probe))
                    .as("the 1000th request never came, so nothing is recorded as matched or applied")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
        }
    }

    @Test
    default void whatTheBackendCannotProveOnInitProducerIdIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the request was applied",
                failing("after", 1, 51, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
                "an error code no contract proves",
                failing("unproven", 1, 4242, RequestPhase.BEFORE_APPLY));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            cells.forEach((what, rule) -> {
                Set<CapabilityId> missing = new HashSet<>(FaultCapabilities.required(rule));
                missing.removeAll(have);
                if (missing.isEmpty()) {
                    return;
                }
                assertThatThrownBy(() -> session.faults().arm(rule))
                        .as("%s is refused, never armed and ignored", what)
                        .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                                assertThat(e.missing()).as("it names exactly what the backend lacks").isEqualTo(missing));
            });
        }
    }
}
