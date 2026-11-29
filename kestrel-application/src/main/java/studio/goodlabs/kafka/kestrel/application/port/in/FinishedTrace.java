// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * What {@link ClusterHandle#finish()} returns (ADR-0014 amendment P2): <em>evidence</em>, not a verdict. It
 * classifies no outcome and evaluates no assertion. A negative claim over a {@link Complete} trace holds only
 * within its declared observation scope and coverage (ADR-0016 section 7).
 */
public sealed interface FinishedTrace {

    /** A subscription from sequence 1 that completed normally: gap-free and with no loss. The only trace a "never" can rest on. */
    record Complete(EventTrace trace) implements FinishedTrace {
        public Complete {
            Objects.requireNonNull(trace, "trace");
            if (!trace.complete()) {
                throw new IllegalArgumentException("a Complete finished trace needs a completed EventTrace");
            }
        }
    }

    /** A live prefix only: completeness cannot be claimed, and nothing can be concluded to have never happened. */
    record Incomplete(Reason reason, List<ScenarioEvent> prefix) implements FinishedTrace {
        public Incomplete {
            Objects.requireNonNull(reason, "reason");
            prefix = List.copyOf(prefix);
        }
    }

    /** Why a trace is not complete. */
    enum Reason {
        /** The backend no longer retained an event the trace needed. */
        LOST,
        /** The stream skipped or repeated a sequence number. */
        GAP,
        /** The stream did not complete within the bound after the session was released. */
        NO_COMPLETION,
        /** The caller was interrupted while draining. */
        CANCELLED,
        /** The handle was closed with a plain {@code close()}: nothing was subscribed from the start. */
        CLOSED_BEFORE_FINISH,
        /** The stream failed in another way, or the events were not a consistent trace. */
        INFRASTRUCTURE
    }
}
