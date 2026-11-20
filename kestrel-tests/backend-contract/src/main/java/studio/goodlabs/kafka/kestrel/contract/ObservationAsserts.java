package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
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
