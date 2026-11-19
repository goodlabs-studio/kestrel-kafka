package studio.goodlabs.kafka.kestrel.application.port.in;

import java.time.Duration;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * How a bounded wait on a {@link FaultHandle} ended (#68). Every way is a distinct variant, so a
 * consumer (and, later, a remote one) can tell a fault that fired from one that did not, and never
 * reads a timeout, a lost observation or a release as a fire.
 *
 * <p>Only {@link Fired} says the event happened. The others say nothing about whether it would
 * have: a {@link TimedOut} is the absence of evidence <em>so far</em>, which a live prefix cannot
 * turn into "never".
 */
public sealed interface FaultWait {

    /** The awaited event was observed, whether it preceded the call or arrived during it. */
    record Fired(ScenarioEvent event) implements FaultWait {
        public Fired {
            Objects.requireNonNull(event, "event");
        }
    }

    /** The bound passed with the event not observed. {@code hits} is how many matches had been seen. */
    record TimedOut(Duration waited, int hits) implements FaultWait {
        public TimedOut {
            Objects.requireNonNull(waited, "waited");
        }
    }

    /**
     * The observation the handle reads failed (an evicted event, a gap, a lost transport), so whether the
     * event happened is not known.
     */
    record ObservationFailed(Throwable cause) implements FaultWait {
        public ObservationFailed {
            Objects.requireNonNull(cause, "cause");
        }
    }

    /**
     * The event did not occur and cannot any more: the handle was disarmed, or the session closed and its
     * event stream completed with the event absent.
     */
    record Released() implements FaultWait {}

    /** The waiting thread was interrupted. The interrupt is left set. */
    record Interrupted() implements FaultWait {}
}
