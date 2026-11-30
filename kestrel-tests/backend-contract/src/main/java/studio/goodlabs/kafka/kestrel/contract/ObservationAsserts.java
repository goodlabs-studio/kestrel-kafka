// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import java.util.List;
import java.util.Optional;

/**
 * Checks of the ordering and causality guarantees (ADR-0006) shared by the per-event contracts.
 *
 * <p>The ordering is per request and per rule, not one rank over everything a request caused: one
 * request may match several rules, and a second rule's match may be recorded after the first rule's
 * fault was applied. What is required is that each event follows its own cause, that a request's
 * observation comes first, and that its response or close comes after the matches and faults it
 * concludes.
 */
final class ObservationAsserts {

    private ObservationAsserts() {}

    /**
     * The trace of {@code events} as the domain validates it. A trace that contradicts the rules of the event model (a connection
     * closed twice, a response on another connection than its request's, a cause that is not an earlier event) is a failure of the
     * contract, so it is raised as the assertion failure it is and not as the {@link IllegalArgumentException} of the model: a
     * harness that tells a contract's assertion from an infrastructure failure must see this one as the assertion.
     */
    static studio.goodlabs.kafka.kestrel.domain.event.EventTrace validTrace(List<ScenarioEvent> events) {
        try {
            return studio.goodlabs.kafka.kestrel.domain.event.EventTrace.snapshot(events);
        } catch (IllegalArgumentException e) {
            throw new AssertionError("the recorded trace contradicts the event model: " + e.getMessage(), e);
        }
    }

    /** As {@link #validTrace}, for a trace that must also be complete (it ends, every request concluded). */
    static studio.goodlabs.kafka.kestrel.domain.event.EventTrace validCompleteTrace(List<ScenarioEvent> events) {
        try {
            return studio.goodlabs.kafka.kestrel.domain.event.EventTrace.completed(events);
        } catch (IllegalArgumentException e) {
            throw new AssertionError("the recorded trace contradicts the event model: " + e.getMessage(), e);
        }
    }

    private static Optional<RequestId> requestOf(ScenarioEvent event) {
        if (event instanceof ScenarioEvent.RequestObserved e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.RuleMatched e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.FaultApplied e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.ResponseWritten e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.ConnectionClosed e) {
            return e.requestId();
        }
        if (event instanceof ScenarioEvent.RequestHoldResolved e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.ResponseWithheld e) {
            return Optional.of(e.requestId());
        }
        if (event instanceof ScenarioEvent.ResponseReleased e) {
            return Optional.of(e.requestId());
        }
        return Optional.empty();
    }

    private static boolean terminal(ScenarioEvent event) {
        return event instanceof ScenarioEvent.ResponseWritten || event instanceof ScenarioEvent.ConnectionClosed;
    }

    /** The semantic cause each event type requires, the order within each request, and every cause before its effect. */
    static void assertOrderAndCausality(List<ScenarioEvent> delivered) {
        for (int i = 0; i < delivered.size(); i++) {
            ScenarioEvent event = delivered.get(i);
            ScenarioEvent cause = null;
            if (event.causedBy().isPresent()) {
                int causeIndex = indexOf(delivered, event.causedBy().get());
                assertThat(causeIndex)
                        .as("%s names a cause that was delivered before it", event)
                        .isGreaterThanOrEqualTo(0)
                        .isLessThan(i);
                cause = delivered.get(causeIndex);
                assertThat(cause.sequence()).as("%s follows its cause in sequence", event).isLessThan(event.sequence());
            }
            assertTypedCause(event, cause);
            assertPositionInRequest(delivered, i);
        }
    }

    /**
     * The causality of a window that begins mid-session, such as a subscription from a rule's arming cursor (ADR-0006: that
     * cursor is the sequence of {@code RuleArmed}, not the start of a causally complete trace). An event in the window can name a
     * cause before it, and whether that cause exists, is of the right kind and belongs to the right request is established
     * only by the events before the window, never by what is missing from it: an identifier proves nothing about a position,
     * and the absence of a request's observation from a window is not evidence that it came earlier.
     *
     * <p>So the window is checked against {@code complete}, the trace from the start of the session up to the window's end,
     * which the caller collected independently. The window must be exactly the tail of that trace, and the whole of it must pass
     * the strict check. A cause that is in neither fails, as does one of the wrong type or request.
     */
    static void assertWindowWithinCausalTrace(List<ScenarioEvent> complete, List<ScenarioEvent> window) {
        if (window.isEmpty()) {
            return;
        }
        int offset = complete.size() - window.size();
        assertThat(offset).as("the trace from the start of the session is at least as long as the window").isGreaterThanOrEqualTo(0);
        for (int i = 0; i < window.size(); i++) {
            ScenarioEvent expected = complete.get(offset + i);
            ScenarioEvent actual = window.get(i);
            assertThat(actual)
                    .as("the window is the tail of the trace from the start: event %d of it must be, in every field (its cause, "
                            + "its request, its type and its payload, not only its identity), the one replayed there", i)
                    .isEqualTo(expected);
        }
        assertOrderAndCausality(complete);
    }

    /**
     * The causality of {@code window} (a subscription from an arming cursor), checked against the trace of the session from its
     * start, which this collects through a second subscription and waits for by sequence, not by time.
     */
    static void assertCausalityOfWindow(ClusterSession session, List<ScenarioEvent> window) {
        if (window.isEmpty()) {
            return;
        }
        long last = window.get(window.size() - 1).sequence();
        ObservationProbe fromStart = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
        {
            assertThat(fromStart.awaitSequence(last, java.time.Duration.ofSeconds(30)))
                    .as("the trace from the start of the session reaches sequence %d; it ended with %s", last, fromStart.error())
                    .isTrue();
            List<ScenarioEvent> complete =
                    fromStart.events().stream().filter(e -> e.sequence() <= last).toList();
            assertWindowWithinCausalTrace(complete, window);
        }
    }

    /**
     * How many distinct requests of {@code api} have been both observed and answered in {@code events}. A boundary that waits for
     * N answered requests is met by N different requests: a second response record of one request, or the response of a request
     * whose observation is not in these events, does not count.
     */
    static long distinctAnsweredRequests(List<ScenarioEvent> events, studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey api) {
        java.util.Set<studio.goodlabs.kafka.kestrel.domain.event.RequestId> observed = new java.util.HashSet<>();
        for (ScenarioEvent e : events) {
            if (e instanceof ScenarioEvent.RequestObserved r && r.api().equals(api)) {
                observed.add(r.requestId());
            }
        }
        return events.stream()
                .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && observed.contains(w.requestId()))
                .map(e -> ((ScenarioEvent.ResponseWritten) e).requestId())
                .distinct()
                .count();
    }

    /** What each event is caused by (ADR-0006), not merely that it names some earlier event. */
    private static void assertTypedCause(ScenarioEvent event, ScenarioEvent cause) {
        if (event instanceof ScenarioEvent.RuleMatched matched) {
            assertThat(cause)
                    .as("%s is caused by the observation of its request", matched)
                    .isInstanceOfSatisfying(ScenarioEvent.RequestObserved.class, observed ->
                            assertThat(observed.requestId()).isEqualTo(matched.requestId()));
        } else if (event instanceof ScenarioEvent.FaultApplied applied) {
            assertThat(cause)
                    .as("%s is caused by the match of its own rule on its own request", applied)
                    .isInstanceOfSatisfying(ScenarioEvent.RuleMatched.class, matched -> {
                        assertThat(matched.ruleId()).isEqualTo(applied.ruleId());
                        assertThat(matched.requestId()).isEqualTo(applied.requestId());
                    });
        } else if (event instanceof ScenarioEvent.ResponseWritten written) {
            assertThat(cause)
                    .as("%s is caused by its request or by the fault that produced it", written)
                    .satisfiesAnyOf(
                            c -> assertThat(c).isInstanceOfSatisfying(ScenarioEvent.RequestObserved.class, observed ->
                                    assertThat(observed.requestId()).isEqualTo(written.requestId())),
                            c -> assertThat(c).isInstanceOfSatisfying(ScenarioEvent.FaultApplied.class, applied ->
                                    assertThat(applied.requestId()).isEqualTo(written.requestId())));
        } else if (event instanceof ScenarioEvent.RequestHoldResolved resolved) {
            assertThat(cause)
                    .as("%s is caused by the fault that established the hold, of its own rule and request", resolved)
                    .isInstanceOfSatisfying(ScenarioEvent.FaultApplied.class, applied -> {
                        assertThat(applied.ruleId()).isEqualTo(resolved.ruleId());
                        assertThat(applied.requestId()).isEqualTo(resolved.requestId());
                    });
        } else if (event instanceof ScenarioEvent.ResponseWithheld withheld) {
            assertThat(cause)
                    .as("%s is caused by the fault that withheld the response", withheld)
                    .isInstanceOfSatisfying(ScenarioEvent.FaultApplied.class, applied -> {
                        assertThat(applied.ruleId()).isEqualTo(withheld.ruleId());
                        assertThat(applied.requestId()).isEqualTo(withheld.requestId());
                    });
        } else if (event instanceof ScenarioEvent.ResponseReleased released) {
            assertThat(cause)
                    .as("%s is caused by the withholding it ends", released)
                    .isInstanceOfSatisfying(ScenarioEvent.ResponseWithheld.class, withheld ->
                            assertThat(withheld.holdId()).isEqualTo(released.holdId()));
        } else if (event instanceof ScenarioEvent.ConnectionClosed closed
                && closed.reason() == ConnectionCloseReason.FAULT) {
            assertThat(cause)
                    .as("%s: a close caused by a fault names the fault that applied it", closed)
                    .isInstanceOfSatisfying(ScenarioEvent.FaultApplied.class, applied ->
                            assertThat(closed.requestId()).contains(applied.requestId()));
        }
    }

    /** A request's observation precedes everything else of it, and nothing of it follows its response or close. */
    private static void assertPositionInRequest(List<ScenarioEvent> delivered, int index) {
        ScenarioEvent event = delivered.get(index);
        Optional<RequestId> request = requestOf(event);
        if (request.isEmpty()) {
            return;
        }
        for (int j = 0; j < index; j++) {
            ScenarioEvent earlier = delivered.get(j);
            if (!requestOf(earlier).equals(request)) {
                continue;
            }
            assertThat(terminal(earlier) && !terminal(event))
                    .as("%s must not be delivered after %s, which concluded the same request", event, earlier)
                    .isFalse();
        }
        if (event instanceof ScenarioEvent.RequestObserved) {
            for (int j = 0; j < index; j++) {
                assertThat(requestOf(delivered.get(j)))
                        .as("%s must come before every other event of its request", event)
                        .isNotEqualTo(request);
            }
        }
    }

    private static int indexOf(List<ScenarioEvent> delivered, EventId id) {
        for (int i = 0; i < delivered.size(); i++) {
            if (delivered.get(i).eventId().equals(id)) {
                return i;
            }
        }
        return -1;
    }
}
