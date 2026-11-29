// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * How a {@link ClusterEvents#await} ended (ADR-0014 amendment P1). Only {@link Matched} says the event happened.
 * {@link TimedOut} and {@link Closed} are never evidence of absence, which needs a completed trace
 * ({@link FinishedTrace}); {@link Lost} says evidence was lost, never that the event did not happen.
 *
 * <p>Provisional before 1.0: a case added later is a listed pre-1.0 change (ADR-0014 P6), so a consumer keeps a
 * default branch that is not a pass.
 */
public sealed interface Awaited {

    /** The event was observed, at {@code at} (its own sequence). */
    record Matched(ScenarioEvent event, ReplayPosition at) implements Awaited {
        public Matched {
            Objects.requireNonNull(event, "event");
            Objects.requireNonNull(at, "at");
        }
    }

    /**
     * The bound passed with no match. {@code lastObserved} is the position after the last event this wait looked at
     * (where a later wait may resume); it says nothing about whether the event would have come.
     */
    record TimedOut(ReplayPosition lastObserved) implements Awaited {
        public TimedOut {
            Objects.requireNonNull(lastObserved, "lastObserved");
        }
    }

    /** The evidence the wait needed was lost (an evicted event, a gap). */
    record Lost(BackendError.ObservationLost loss) implements Awaited {
        public Lost {
            Objects.requireNonNull(loss, "loss");
        }
    }

    /** The handle closed during the wait, after every retained event was read without a match. */
    record Closed(ReplayPosition lastObserved) implements Awaited {
        public Closed {
            Objects.requireNonNull(lastObserved, "lastObserved");
        }
    }
}
