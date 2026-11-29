// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.time.Duration;
import java.util.Objects;
import java.util.OptionalLong;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * How a bounded wait on a {@link FaultHandle} ended (#68). Every way is a distinct variant, so a
 * consumer (and, later, a remote one) can tell a fault that fired from one that did not, and never
 * reads a timeout, a lost observation or a release as a fire.
 *
 * <p>Only {@link Fired} says the event happened. The others say nothing about whether it would
 * have: a {@link TimedOut} is the absence of evidence <em>so far</em>, which a live prefix cannot
 * turn into "never", and a {@link Released} is only that the handle stopped listening.
 *
 * <p><b>Provisional before 1.0.</b> The shape (a wait specific to a fault handle, with these variants)
 * is not designed yet: the API design wants one general await primitive over observations and a status
 * that names its evidence source (a delivered event, a completed trace, the backend's own claim). Do not
 * build on the exact variants; they may be replaced by that primitive.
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
     *
     * @param requested the sequence the handle needed next when it failed; empty when it is not known
     * @param oldestRetained the oldest sequence the backend still retained, when the failure was the loss of
     *     an event it no longer holds ({@code BackendError.ObservationLost}); empty otherwise
     */
    record ObservationFailed(Throwable cause, OptionalLong requested, OptionalLong oldestRetained)
            implements FaultWait {
        public ObservationFailed {
            Objects.requireNonNull(cause, "cause");
            Objects.requireNonNull(requested, "requested");
            Objects.requireNonNull(oldestRetained, "oldestRetained");
        }

        /** A failure with no known positions. */
        public ObservationFailed(Throwable cause) {
            this(cause, OptionalLong.empty(), OptionalLong.empty());
        }
    }

    /**
     * This handle stopped listening: it was disarmed or released, or its event stream ended, before the
     * awaited event was delivered to it. It does <em>not</em> say the event did not happen and is never
     * evidence of absence: a request the rule matched before it was disarmed is unaffected by the disarm
     * (see {@code FaultHandle.disarm()}), so its {@code FaultApplied} can still be recorded, and only a
     * completed trace supports "never".
     */
    record Released() implements FaultWait {}

    /** The waiting thread was interrupted. The interrupt is left set. */
    record Interrupted() implements FaultWait {}
}
