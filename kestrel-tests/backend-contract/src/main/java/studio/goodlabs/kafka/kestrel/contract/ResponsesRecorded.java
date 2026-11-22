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

    private static final Duration POLL = Duration.ofMillis(10);

    private ResponsesRecorded() {}

    /**
     * Waits until every request the session recorded from sequence {@code since} on (up to {@code recorded}, read at
     * each look) has its response in the observed trace, for at most {@code timeout}. A caller that has already
     * settled what came before passes the sequence after it: a session keeps a bounded trace, so reading from
     * the start is not always possible, and a response to an earlier request is not judged here.
     */
    public static void await(ClusterSession session, long since, LongSupplier recorded, Duration timeout) {
        ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(Math.max(1, since)));
        await(() -> {
            probe.error().ifPresent(e -> {
                throw new AssertionError("the observation stream failed while waiting for responses", e);
            });
            return probe.events();
        }, Math.max(1, since) - 1, recorded, timeout, POLL);
    }

    /**
     * The same wait over any source of the live prefix of the trace; the source is read afresh at each look and
     * starts after sequence {@code floor}.
     */
    static void await(
            Supplier<List<ScenarioEvent>> events, long floor, LongSupplier recorded, Duration timeout, Duration poll) {
        long deadline = System.nanoTime() + timeout.toNanos();
        String why;
        while (true) {
            // The boundary is read before the trace, so a trace that reaches it has seen everything recorded by then.
            long boundary = recorded.getAsLong();
            List<ScenarioEvent> seen = events.get();
            long last = seen.isEmpty() ? floor : seen.get(seen.size() - 1).sequence();
            if (last < boundary) {
                why = "the observed trace is at sequence " + last + " and the backend has recorded sequence " + boundary;
            } else {
                List<String> pending = unanswered(seen);
                if (pending.isEmpty()) {
                    return;
                }
                why = "no ResponseWritten for " + String.join(", ", pending);
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("the preparation did not settle within " + timeout + ": " + why
                        + " (a snapshot is a live prefix: this is a fixture failure, not evidence about the backend)");
            }
            try {
                Thread.sleep(poll.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting for the preparation to settle: " + why, e);
            }
        }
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
