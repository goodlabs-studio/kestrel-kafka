// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.time.Duration;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.ArrayList;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import java.util.HashSet;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * Completion-boundary synchronisation for a preparation (ADR-0006). A transport records a response after it has
 * written it, so the client can finish a preparation while the response to its last request is still to be
 * recorded; a rule armed then, with a replay cursor fixed then, would let the probe see that response without its
 * request. This waits for evidence, not for silence: every request recorded so far must have its
 * {@code ResponseWritten}, except a request that is legitimately never answered (marked
 * {@code responseAttributionUnknown}, the documented ApiVersions and Metadata tolerance, or whose own connection
 * a fault closed), and the trace read must have caught up with the backend's last recorded sequence. The trace
 * judged is a snapshot, a live prefix: it is never read as proof that anything did not happen. If the evidence does
 * not arrive within the bound the caller gets an {@link AssertionError} naming what is missing; it never proceeds.
 */
public final class ResponsesRecorded {

    private ResponsesRecorded() {}

    /**
     * Starts watching the session, live, <em>before</em> the preparation's traffic: a session keeps a bounded trace,
     * so a trace read from the start after the traffic can already have lost its beginning. What the session
     * recorded before this call is not judged here (a caller settles its earlier traffic with its own watch). Call
     * {@link Watch#await} once the client's preparation requests have finished.
     */
    public static Watch watch(ClusterSession session, LongSupplier recorded) {
        ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
        // Read after the subscription is established: nothing recorded after this point can be missed.
        return new Watch(probe, recorded, recorded.getAsLong());
    }

    /** A live view of the trace since {@link #watch}. */
    public static final class Watch {
        private final ObservationProbe probe;
        private final LongSupplier recorded;
        private final long floor;

        private Watch(ObservationProbe probe, LongSupplier recorded, long floor) {
            this.probe = probe;
            this.recorded = recorded;
            this.floor = floor;
        }

        /**
         * Waits until every request recorded since the watch began (up to the backend's last recorded sequence, read
         * at each look) has its response in the observed trace, for at most {@code timeout}; fails with an
         * {@link AssertionError} naming what is missing otherwise.
         */
        public void await(Duration timeout) {
            ResponsesRecorded.await(probe, floor, recorded, timeout);
        }
    }

    /**
     * Waits on the probe, which wakes on every event it receives and on the end of its stream, for the trace to reach the
     * backend's last recorded sequence (read before the trace, so a trace that reaches it has seen everything recorded by then)
     * with every request answered. {@code timeout} is a real-time bound on the test: it ends a wait that no event will end, and
     * is never read as evidence that a response did not come. A stream that ends first ends the wait at once.
     */
    static void await(ObservationProbe probe, long floor, LongSupplier recorded, Duration timeout) {
        long boundary = recorded.getAsLong();
        boolean settled = probe.awaitMatching(seen -> why(seen, floor, boundary).isEmpty(), timeout);
        probe.error().ifPresent(e -> {
            throw new AssertionError("the observation stream failed while waiting for responses", e);
        });
        if (!settled) {
            throw new AssertionError("the preparation did not settle: " + why(probe.events(), floor, boundary).orElse("its stream ended")
                    + " (a snapshot is a live prefix: this is a fixture failure, not evidence about the backend)");
        }
    }

    /** What the trace still lacks of being settled at {@code boundary}, or empty if it lacks nothing. */
    private static java.util.Optional<String> why(List<ScenarioEvent> seen, long floor, long boundary) {
        long last = seen.isEmpty() ? floor : seen.get(seen.size() - 1).sequence();
        if (last < boundary) {
            return java.util.Optional.of("the observed trace is at sequence " + last + " and the backend has recorded sequence " + boundary);
        }
        List<String> pending = unanswered(seen);
        return pending.isEmpty() ? java.util.Optional.empty() : java.util.Optional.of("no ResponseWritten for " + String.join(", ", pending));
    }

    /**
     * The requests observed in {@code seen} that are neither answered nor legitimately never answered. Events that
     * name a request observed before {@code seen} began are not about any request here and are ignored. This reads
     * a live prefix and never claims absence: it only says which responses are still to be waited for.
     */
    private static List<String> unanswered(List<ScenarioEvent> seen) {
        Set<RequestId> done = new HashSet<>();
        for (ScenarioEvent event : seen) {
            if (event instanceof ScenarioEvent.ResponseWritten e) {
                done.add(e.requestId());
            } else if (event instanceof ScenarioEvent.ConnectionClosed e && e.requestId().isPresent()) {
                done.add(e.requestId().get());
            } else if (event instanceof ScenarioEvent.RequestHoldResolved e && e.state() == HoldState.DISCARDED) {
                done.add(e.requestId());
            } else if (event instanceof ScenarioEvent.ResponseReleased e && e.state() == HoldState.DISCARDED) {
                done.add(e.requestId());
            }
        }
        List<String> pending = new ArrayList<>();
        for (ScenarioEvent event : seen) {
            if (event instanceof ScenarioEvent.RequestObserved r
                    && !r.responseAttributionUnknown()
                    && !done.contains(r.requestId())) {
                pending.add(r.requestId().value() + " (api " + r.api() + ")");
            }
        }
        return pending;
    }
}
