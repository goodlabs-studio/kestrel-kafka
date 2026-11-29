// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * An observation trace, for asking what happened to requests (ADR-0006). It is built only from a
 * trace that is intact: sequences run from 1 without a gap or repeat, every event has a unique id,
 * every cause is an earlier event of the trace and is the kind of event, of the same request and the
 * same rule, that ADR-0006 gives it as cause, and every request-level event names a request that was
 * observed. Anything else is a corrupt trace and is refused, because a question put to it would be
 * answered from what happens to be there; whoever holds a lost or gapped trace has an infrastructure
 * failure, not an empty answer.
 *
 * <p><b>Intact is not finished.</b> A gap-free prefix proves nothing about what comes after it, so a
 * trace says whether it is {@link #complete()}. A {@link #snapshot} is a prefix of a stream that may
 * still grow: what it shows has happened, and what it does not show may still happen. Only a
 * {@link #completed} trace, which the caller builds after the backend ended the stream (the runner
 * closes the session and waits for the subscription to complete), supports "never" and "no".
 *
 * <p>Events are related by {@code requestId} and {@code causedBy} only. {@code sequence} is
 * observation order and the trace offers no ordering question across requests: two independent
 * requests can execute concurrently while their events receive consecutive sequences.
 */
public final class EventTrace {

    private final List<ScenarioEvent> events;
    private final Map<EventId, ScenarioEvent> byId = new HashMap<>();
    private final Map<RequestId, RequestView> views = new LinkedHashMap<>();
    private final Map<ConnectionId, List<ScenarioEvent.ConnectionClosed>> connectionCloses = new LinkedHashMap<>();

    private final boolean complete;

    private EventTrace(List<ScenarioEvent> events, boolean complete) {
        this.events = events;
        this.complete = complete;
        long expected = 1;
        for (ScenarioEvent event : events) {
            if (event.sequence() != expected) {
                throw new IllegalArgumentException("not a complete trace: expected sequence " + expected
                        + " but found " + event.sequence());
            }
            expected++;
            if (byId.put(event.eventId(), event) != null) {
                throw new IllegalArgumentException("event id used twice: " + event.eventId());
            }
            if (event.causedBy().isPresent() && !byId.containsKey(event.causedBy().get())) {
                throw new IllegalArgumentException("event " + event.eventId() + " is caused by "
                        + event.causedBy().get() + ", which is not an earlier event of the trace");
            }
            if (event instanceof ScenarioEvent.ConnectionClosed closed
                    && closed.requestId().isPresent()
                    && closed.causedBy().isEmpty()) {
                // Without a cause the trace cannot tell the fault of that request from any other reason
                // the connection closed, and neverAnswered() would conclude from it.
                throw new IllegalArgumentException("event " + event.eventId() + " closes a connection for request "
                        + closed.requestId().get() + " but names no FaultApplied that caused it");
            }
            if (event instanceof ScenarioEvent.ConnectionClosed refused && refused.reason() == ConnectionCloseReason.REFUSED
                    && (refused.requestId().isPresent()
                            || refused.causedBy().isEmpty()
                            || !(byId.get(refused.causedBy().get()) instanceof ScenarioEvent.RuleArmed))) {
                // A refusal acts before anything is read: it names no request and the only fact that belongs to it is
                // the arming of the connection rule that refused it (ADR-0015 amendment, D2-01).
                throw new IllegalArgumentException("event " + event.eventId() + " is a refused connection and must name "
                        + "no request and be caused by the RuleArmed of its rule");
            }
            event.causedBy().ifPresent(cause -> checkCause(event, byId.get(cause)));
        }
        index();
    }

    /**
     * The causes ADR-0006 gives each event: a match is caused by the observation of the request it
     * matched, a fault by the match of its own rule on its own request, a response by the observation
     * of its request or by the fault that produced it for that request, and a close tied to a request
     * by the fault applied to that request. A cause that is an earlier event but the wrong one would
     * let a fault of one request be filed under another.
     */
    private static void checkCause(ScenarioEvent event, ScenarioEvent cause) {
        if (event instanceof ScenarioEvent.RuleMatched e) {
            if (!(cause instanceof ScenarioEvent.RequestObserved r) || !r.requestId().equals(e.requestId())) {
                throw wrongCause(event, cause, "the RequestObserved of request " + e.requestId());
            }
        } else if (event instanceof ScenarioEvent.FaultApplied e) {
            if (!(cause instanceof ScenarioEvent.RuleMatched m)
                    || !m.requestId().equals(e.requestId())
                    || !m.ruleId().equals(e.ruleId())) {
                throw wrongCause(event, cause, "the RuleMatched of rule " + e.ruleId() + " on request " + e.requestId());
            }
        } else if (event instanceof ScenarioEvent.ResponseWritten e) {
            boolean ofItsRequest = cause instanceof ScenarioEvent.RequestObserved r && r.requestId().equals(e.requestId());
            boolean ofItsFault = cause instanceof ScenarioEvent.FaultApplied f && f.requestId().equals(e.requestId());
            if (!ofItsRequest && !ofItsFault) {
                throw wrongCause(event, cause, "the RequestObserved or FaultApplied of request " + e.requestId());
            }
        } else if (event instanceof ScenarioEvent.ConnectionClosed e && e.requestId().isPresent()) {
            if (!(cause instanceof ScenarioEvent.FaultApplied f) || !f.requestId().equals(e.requestId().get())) {
                throw wrongCause(event, cause, "the FaultApplied of request " + e.requestId().get());
            }
        } else if (event instanceof ScenarioEvent.RequestHoldResolved e) {
            if (!(cause instanceof ScenarioEvent.FaultApplied f)
                    || !f.requestId().equals(e.requestId())
                    || !f.ruleId().equals(e.ruleId())) {
                throw wrongCause(event, cause, "the FaultApplied of rule " + e.ruleId() + " on request " + e.requestId());
            }
        } else if (event instanceof ScenarioEvent.ResponseWithheld e) {
            if (!(cause instanceof ScenarioEvent.FaultApplied f)
                    || !f.requestId().equals(e.requestId())
                    || !f.ruleId().equals(e.ruleId())) {
                throw wrongCause(event, cause, "the FaultApplied of rule " + e.ruleId() + " on request " + e.requestId());
            }
        } else if (event instanceof ScenarioEvent.ResponseReleased e) {
            if (!(cause instanceof ScenarioEvent.ResponseWithheld w)
                    || !w.requestId().equals(e.requestId())
                    || !w.holdId().equals(e.holdId())) {
                throw wrongCause(event, cause, "the ResponseWithheld of hold " + e.holdId() + " on request " + e.requestId());
            }
        }
    }

    private static IllegalArgumentException wrongCause(ScenarioEvent event, ScenarioEvent cause, String expected) {
        return new IllegalArgumentException("event " + event.eventId() + " is caused by " + cause.eventId()
                + " (" + cause.getClass().getSimpleName() + "), where ADR-0006 requires " + expected);
    }

    /**
     * A prefix of a stream that may still grow, intact from sequence 1. Use it to read what has
     * happened; it cannot support a conclusion that something did not or will not happen.
     */
    public static EventTrace snapshot(List<ScenarioEvent> events) {
        return new EventTrace(List.copyOf(Objects.requireNonNull(events, "events")), false);
    }

    /**
     * The whole trace of a stream the backend has ended, intact from sequence 1. The caller
     * establishes that the backend completed it (the subscription ended normally after the session was
     * closed); this class cannot, and a trace that was not finished must not be built this way.
     */
    public static EventTrace completed(List<ScenarioEvent> events) {
        return new EventTrace(List.copyOf(Objects.requireNonNull(events, "events")), true);
    }

    /** Whether the stream this trace was read from had ended. See {@link #snapshot} and {@link #completed}. */
    public boolean complete() {
        return complete;
    }

    private void index() {
        Map<RequestId, ScenarioEvent.RequestObserved> requests = new LinkedHashMap<>();
        for (ScenarioEvent event : events) {
            if (event instanceof ScenarioEvent.RequestObserved r && requests.put(r.requestId(), r) != null) {
                throw new IllegalArgumentException("request observed twice: " + r.requestId());
            }
        }
        Map<RequestId, List<ScenarioEvent.RuleMatched>> matches = new HashMap<>();
        Map<RequestId, List<ScenarioEvent.FaultApplied>> faults = new HashMap<>();
        Map<RequestId, ScenarioEvent.ResponseWritten> responses = new HashMap<>();
        Map<RequestId, List<ScenarioEvent.ConnectionClosed>> closes = new HashMap<>();
        Map<RequestId, ScenarioEvent.RequestHoldResolved> holdResolutions = new HashMap<>();
        Map<RequestId, ScenarioEvent.ResponseWithheld> withheld = new HashMap<>();
        Map<RequestId, ScenarioEvent.ResponseReleased> released = new HashMap<>();
        java.util.Set<HoldId> resolvedHolds = new java.util.HashSet<>();
        for (ScenarioEvent event : events) {
            if (event instanceof ScenarioEvent.RequestHoldResolved e) {
                requireKnown(requests, e.requestId(), e);
                requireAttributable(requests, e.requestId(), e);
                requireSameConnection(requests.get(e.requestId()).connection(), Optional.of(e.connection()), e, e.requestId());
                if (!resolvedHolds.add(e.holdId()) || holdResolutions.put(e.requestId(), e) != null) {
                    throw new IllegalArgumentException("hold " + e.holdId() + " of request " + e.requestId()
                            + " was resolved twice: a hold ends in exactly one terminal state");
                }
            } else if (event instanceof ScenarioEvent.ResponseWithheld e) {
                requireKnown(requests, e.requestId(), e);
                requireAttributable(requests, e.requestId(), e);
                if (withheld.put(e.requestId(), e) != null) {
                    throw new IllegalArgumentException("the response of " + e.requestId() + " was withheld twice");
                }
            } else if (event instanceof ScenarioEvent.ResponseReleased e) {
                requireKnown(requests, e.requestId(), e);
                if (!resolvedHolds.add(e.holdId()) || released.put(e.requestId(), e) != null) {
                    throw new IllegalArgumentException("hold " + e.holdId() + " of request " + e.requestId()
                            + " was resolved twice: a hold ends in exactly one terminal state");
                }
            }
            if (event instanceof ScenarioEvent.RuleMatched e) {
                requireKnown(requests, e.requestId(), e);
                matches.computeIfAbsent(e.requestId(), k -> new ArrayList<>()).add(e);
            } else if (event instanceof ScenarioEvent.FaultApplied e) {
                requireKnown(requests, e.requestId(), e);
                requireAttributable(requests, e.requestId(), e);
                faults.computeIfAbsent(e.requestId(), k -> new ArrayList<>()).add(e);
            } else if (event instanceof ScenarioEvent.ResponseWritten e) {
                requireKnown(requests, e.requestId(), e);
                requireAttributable(requests, e.requestId(), e);
                requireSameConnection(requests.get(e.requestId()).connection(), e.connection(), e, e.requestId());
                if (responses.put(e.requestId(), e) != null) {
                    throw new IllegalArgumentException("two responses written for " + e.requestId());
                }
            } else if (event instanceof ScenarioEvent.ConnectionClosed e && e.requestId().isPresent()) {
                requireKnown(requests, e.requestId().get(), e);
                requireAttributable(requests, e.requestId().get(), e);
                if (e.connection().isPresent()) {
                    requireSameConnection(
                            requests.get(e.requestId().get()).connection(), e.connection(), e, e.requestId().get());
                }
                closes.computeIfAbsent(e.requestId().get(), k -> new ArrayList<>()).add(e);
            }
            if (event instanceof ScenarioEvent.ConnectionClosed e && e.connection().isPresent()) {
                List<ScenarioEvent.ConnectionClosed> already =
                        connectionCloses.computeIfAbsent(e.connection().get(), k -> new ArrayList<>());
                if (!already.isEmpty()) {
                    // A backend that names connections reports one close per connection, whatever the cause.
                    throw new IllegalArgumentException(e.eventId() + " closes connection " + e.connection().get()
                            + ", which was closed twice (first by " + already.get(0).eventId() + ")");
                }
                already.add(e);
            }
        }
        for (ScenarioEvent.ResponseWritten response : responses.values()) {
            ScenarioEvent.RequestHoldResolved resolution = holdResolutions.get(response.requestId());
            if (resolution != null && resolution.state() == HoldState.DISCARDED) {
                throw new IllegalArgumentException(response.eventId() + " is a response written for request "
                        + response.requestId() + ", which was discarded: a discarded request is never processed and never answered");
            }
            ScenarioEvent.ResponseReleased drop = released.get(response.requestId());
            if (drop != null && drop.state() == HoldState.DISCARDED) {
                throw new IllegalArgumentException(response.eventId() + " is a response written for request "
                        + response.requestId() + ", whose withheld response was dropped");
            }
            if (drop != null && drop.delivery().isPresent() && !drop.delivery().get().claimsWrite()) {
                throw new IllegalArgumentException(response.eventId() + " is a response written for request "
                        + response.requestId() + ", whose retained response was recorded as " + drop.delivery().get().outcome()
                        + ": no delivery is claimed on a connection whose close was observed first, or on a write that failed");
            }
            // A response is never written on a connection after its close: no backend can claim a write on a terminated connection.
            if (response.connection().isPresent()) {
                List<ScenarioEvent.ConnectionClosed> closed = connectionCloses.get(response.connection().get());
                if (closed != null && !closed.isEmpty() && closed.get(0).sequence() < response.sequence()) {
                    throw new IllegalArgumentException(response.eventId() + " is a response written for request "
                            + response.requestId() + " on connection " + response.connection().get() + ", which " + closed.get(0).eventId()
                            + " had already closed: no write is claimed on a terminated connection");
                }
            }
        }
        for (Map.Entry<RequestId, ScenarioEvent.RequestObserved> entry : requests.entrySet()) {
            RequestId id = entry.getKey();
            views.put(id, new RequestView(
                    entry.getValue(),
                    matches.getOrDefault(id, List.of()),
                    faults.getOrDefault(id, List.of()),
                    Optional.ofNullable(responses.get(id)),
                    closes.getOrDefault(id, List.of()),
                    Optional.ofNullable(holdResolutions.get(id)),
                    Optional.ofNullable(withheld.get(id)),
                    Optional.ofNullable(released.get(id)),
                    complete));
        }
    }

    /**
     * A request marked {@code responseAttributionUnknown} is one the backend could not tie any response,
     * close or fault to. Evidence that attributes one anyway contradicts the marker, and a trace that
     * contradicts itself is refused like any other: it could not say which of the two to believe.
     */
    private static void requireAttributable(
            Map<RequestId, ScenarioEvent.RequestObserved> requests, RequestId id, ScenarioEvent event) {
        if (requests.get(id).responseAttributionUnknown()) {
            throw new IllegalArgumentException(event.eventId() + " (" + event.getClass().getSimpleName()
                    + ") is attributed to request " + id + ", which is marked responseAttributionUnknown: the "
                    + "backend said no response, close or fault could be tied to it");
        }
    }

    /**
     * A response, or a close tied to a request, is on the connection its request is bound to (#120).
     * Naming another one, or naming one for a request that has no binding, contradicts the request's
     * immutable binding, so the trace is refused. A side that does not report a connection says
     * nothing and cannot contradict.
     */
    private static void requireSameConnection(
            Optional<ConnectionId> bound, Optional<ConnectionId> named, ScenarioEvent event, RequestId request) {
        if (named.isEmpty()) {
            return;
        }
        if (bound.isEmpty()) {
            throw new IllegalArgumentException(event.eventId() + " names connection " + named.get() + " for request "
                    + request + ", which has no connection binding");
        }
        if (!bound.get().equals(named.get())) {
            throw new IllegalArgumentException(event.eventId() + " names connection " + named.get() + " for request "
                    + request + ", which is bound to connection " + bound.get());
        }
    }

    private static void requireKnown(
            Map<RequestId, ScenarioEvent.RequestObserved> requests, RequestId id, ScenarioEvent event) {
        if (!requests.containsKey(id)) {
            throw new IllegalArgumentException(event.eventId() + " names request " + id + ", which was never observed");
        }
    }

    /** Every event, in the order they were recorded. */
    public List<ScenarioEvent> events() {
        return events;
    }

    /** Every observed request with what the trace relates to it, in the order they were observed. */
    public List<RequestView> requests() {
        return List.copyOf(views.values());
    }

    public Optional<RequestView> request(RequestId id) {
        return Optional.ofNullable(views.get(id));
    }

    /** The requests {@code filter} selects. Requests it cannot decide are not in this list: see {@link #undecidable}. */
    public List<RequestView> requests(RequestFilter filter) {
        return views.values().stream()
                .filter(v -> filter.evaluate(v.request()) == Decision.MATCHES)
                .toList();
    }

    /**
     * The requests {@code filter} could not decide because they do not report what it needs. A
     * conclusion that "no request matched" holds only when this is empty.
     */
    public List<RequestView> undecidable(RequestFilter filter) {
        return views.values().stream()
                .filter(v -> filter.evaluate(v.request()) == Decision.NOT_REPORTED)
                .toList();
    }

    /** The written responses {@code filter} selects. */
    public List<ScenarioEvent.ResponseWritten> responses(ResponseFilter filter) {
        return responsesWhere(filter, Decision.MATCHES);
    }

    /** The written responses {@code filter} could not decide. */
    public List<ScenarioEvent.ResponseWritten> undecidableResponses(ResponseFilter filter) {
        return responsesWhere(filter, Decision.NOT_REPORTED);
    }

    private List<ScenarioEvent.ResponseWritten> responsesWhere(ResponseFilter filter, Decision wanted) {
        return events.stream()
                .filter(ScenarioEvent.ResponseWritten.class::isInstance)
                .map(ScenarioEvent.ResponseWritten.class::cast)
                .filter(w -> filter.evaluate(w) == wanted)
                .toList();
    }

    /**
     * The closes of {@code connection}: one for a connection that closed and whose backend names
     * connections, none for one that is still open or that the trace has no close for. A trace never
     * holds two (it is refused), so this is never longer than one.
     */
    public List<ScenarioEvent.ConnectionClosed> closesOf(ConnectionId connection) {
        return List.copyOf(connectionCloses.getOrDefault(connection, List.of()));
    }

    /** The events directly caused by {@code event}. */
    public List<ScenarioEvent> effectsOf(ScenarioEvent event) {
        return events.stream().filter(e -> e.causedBy().equals(Optional.of(event.eventId()))).toList();
    }

    /** The chain of causes of {@code event}, nearest first. A request or rule event starts a chain, so it has none. */
    public List<ScenarioEvent> causesOf(ScenarioEvent event) {
        List<ScenarioEvent> chain = new ArrayList<>();
        Optional<EventId> next = event.causedBy();
        while (next.isPresent()) {
            ScenarioEvent cause = byId.get(next.get());
            chain.add(cause);
            next = cause.causedBy();
        }
        return chain;
    }
}
