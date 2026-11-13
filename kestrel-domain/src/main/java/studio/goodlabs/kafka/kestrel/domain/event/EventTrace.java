package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * A complete observation trace, for asking what happened to requests (ADR-0006). It is built only
 * from a trace that is whole: sequences run from 1 without a gap or repeat, every event has a unique
 * id, every cause is an earlier event of the trace, and every request-level event names a request
 * that was observed. Anything else is a corrupt or incomplete trace and is refused, because a
 * question put to it would be answered from what happens to be there; whoever holds a lost or
 * gapped trace has an infrastructure failure, not an empty answer.
 *
 * <p>Events are related by {@code requestId} and {@code causedBy} only. {@code sequence} is
 * observation order and the trace offers no ordering question across requests: two independent
 * requests can execute concurrently while their events receive consecutive sequences.
 */
public final class EventTrace {

    private final List<ScenarioEvent> events;
    private final Map<EventId, ScenarioEvent> byId = new HashMap<>();
    private final Map<RequestId, RequestView> views = new LinkedHashMap<>();

    private EventTrace(List<ScenarioEvent> events) {
        this.events = events;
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
        }
        index();
    }

    /** The trace made of {@code events}, which must be complete from sequence 1. */
    public static EventTrace of(List<ScenarioEvent> events) {
        return new EventTrace(List.copyOf(Objects.requireNonNull(events, "events")));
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
        for (ScenarioEvent event : events) {
            if (event instanceof ScenarioEvent.RuleMatched e) {
                requireKnown(requests, e.requestId(), e);
                matches.computeIfAbsent(e.requestId(), k -> new ArrayList<>()).add(e);
            } else if (event instanceof ScenarioEvent.FaultApplied e) {
                requireKnown(requests, e.requestId(), e);
                faults.computeIfAbsent(e.requestId(), k -> new ArrayList<>()).add(e);
            } else if (event instanceof ScenarioEvent.ResponseWritten e) {
                requireKnown(requests, e.requestId(), e);
                if (responses.put(e.requestId(), e) != null) {
                    throw new IllegalArgumentException("two responses written for " + e.requestId());
                }
            } else if (event instanceof ScenarioEvent.ConnectionClosed e && e.requestId().isPresent()) {
                requireKnown(requests, e.requestId().get(), e);
                closes.computeIfAbsent(e.requestId().get(), k -> new ArrayList<>()).add(e);
            }
        }
        for (Map.Entry<RequestId, ScenarioEvent.RequestObserved> entry : requests.entrySet()) {
            RequestId id = entry.getKey();
            views.put(id, new RequestView(
                    entry.getValue(),
                    matches.getOrDefault(id, List.of()),
                    faults.getOrDefault(id, List.of()),
                    Optional.ofNullable(responses.get(id)),
                    closes.getOrDefault(id, List.of())));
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
