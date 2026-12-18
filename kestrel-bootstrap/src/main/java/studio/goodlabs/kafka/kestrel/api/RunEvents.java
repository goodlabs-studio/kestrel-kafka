// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * A cursor over the events of one run, the same sequence a remote client reads from {@code StreamRunEvents}. The run keeps a
 * bounded window of its most recent events; a cursor older than the window is {@link ObservationLost}, never a silent skip.
 * The facts that conditions rest on ({@link RunCondition}) are retained for the whole run whatever the window holds.
 */
public interface RunEvents {
    /** What a reader asked for was dropped from the window. */
    final class ObservationLost extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final long requestedAfter;
        private final long oldestRetained;

        public ObservationLost(long requestedAfter, long oldestRetained) {
            super("events after " + requestedAfter + " were requested but the oldest retained event is " + oldestRetained);
            this.requestedAfter = requestedAfter;
            this.oldestRetained = oldestRetained;
        }

        /** The cursor the reader passed. */
        public long requestedAfter() { return requestedAfter; }

        /** The sequence of the oldest event still retained. */
        public long oldestRetained() { return oldestRetained; }
    }

    /**
     * The retained events strictly after {@code sequence} (0: from the first), oldest first; empty when there are none yet.
     *
     * @throws ObservationLost if an event after {@code sequence} is no longer retained
     * @throws IllegalArgumentException if {@code sequence} is negative or beyond the last event the run recorded
     */
    List<RunEvent> after(long sequence);

    /**
     * The event right after {@code afterSequence}, waiting at most {@code bound} for it. Empty if none came in time (not
     * cancellation, and no statement about the run), and at once if {@code afterSequence} is the terminal event: nothing
     * follows it.
     *
     * @throws ObservationLost if that event is no longer retained
     * @throws IllegalArgumentException if the bound is not positive, or the cursor is negative or beyond the last event
     */
    Optional<RunEvent> next(long afterSequence, Duration bound) throws InterruptedException;
}
