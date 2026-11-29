// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * What an {@link AwaitQuery} looks for (ADR-0014 amendment P1): a <em>closed vocabulary</em> built from the filters
 * an observation trace already has, so it is data and can be carried over a wire, never a predicate. Every filter
 * that is present must hold; an event that does not carry the attribute a filter names does not match it.
 *
 * <p>Provisional before 1.0: typed field values (ADR-0006) are not part of the vocabulary yet, and it grows one
 * filter at a time, by a scenario that needs it.
 *
 * @param type the event type, or empty for any
 * @param request the request the event concerns
 * @param rule the rule the event concerns
 * @param causedBy the event that caused it
 * @param api the Kafka API of the request, which only a {@code RequestObserved} states
 */
public record EventMatch(
        Optional<Type> type,
        Optional<RequestId> request,
        Optional<RuleId> rule,
        Optional<EventId> causedBy,
        Optional<KafkaApiKey> api) {

    /** The observation event types of ADR-0006. */
    public enum Type {
        RULE_ARMED,
        REQUEST_OBSERVED,
        RULE_MATCHED,
        FAULT_APPLIED,
        RESPONSE_WRITTEN,
        CONNECTION_CLOSED,
        CONNECTION_STALLED,
        RESPONSE_SNAPSHOT_ACQUIRED,
        CONTROLLER_REQUEST_DELEGATED,
        CONTROLLER_MOVED
    }

    public EventMatch {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(rule, "rule");
        Objects.requireNonNull(causedBy, "causedBy");
        Objects.requireNonNull(api, "api");
    }

    /** Matches every event. */
    public static EventMatch any() {
        return new EventMatch(Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    public static EventMatch ofType(Type type) {
        return any().withType(type);
    }

    /** A fault of {@code rule} was applied: the match {@code FaultHandle.waitFired} reduces to. */
    public static EventMatch faultApplied(RuleId rule) {
        return ofType(Type.FAULT_APPLIED).withRule(rule);
    }

    public EventMatch withType(Type value) {
        return new EventMatch(Optional.of(value), request, rule, causedBy, api);
    }

    public EventMatch withRequest(RequestId value) {
        return new EventMatch(type, Optional.of(value), rule, causedBy, api);
    }

    public EventMatch withRule(RuleId value) {
        return new EventMatch(type, request, Optional.of(value), causedBy, api);
    }

    public EventMatch withCausedBy(EventId value) {
        return new EventMatch(type, request, rule, Optional.of(value), api);
    }

    public EventMatch withApi(KafkaApiKey value) {
        return new EventMatch(type, request, rule, causedBy, Optional.of(value));
    }

    /** The type of an event: every permitted event is mapped, and a type added later is refused rather than guessed. */
    public static Type typeOf(ScenarioEvent event) {
        if (event instanceof ScenarioEvent.RuleArmed) {
            return Type.RULE_ARMED;
        }
        if (event instanceof ScenarioEvent.RequestObserved) {
            return Type.REQUEST_OBSERVED;
        }
        if (event instanceof ScenarioEvent.RuleMatched) {
            return Type.RULE_MATCHED;
        }
        if (event instanceof ScenarioEvent.FaultApplied) {
            return Type.FAULT_APPLIED;
        }
        if (event instanceof ScenarioEvent.ResponseWritten) {
            return Type.RESPONSE_WRITTEN;
        }
        if (event instanceof ScenarioEvent.ConnectionClosed) {
            return Type.CONNECTION_CLOSED;
        }
        if (event instanceof ScenarioEvent.ConnectionStalled) {
            return Type.CONNECTION_STALLED;
        }
        if (event instanceof ScenarioEvent.ControllerRequestDelegated) {
            return Type.CONTROLLER_REQUEST_DELEGATED;
        }
        if (event instanceof ScenarioEvent.ControllerMoved) {
            return Type.CONTROLLER_MOVED;
        }
        if (event instanceof ScenarioEvent.ResponseSnapshotAcquired) {
            return Type.RESPONSE_SNAPSHOT_ACQUIRED;
        }
        throw new IllegalArgumentException("an event type EventMatch does not know: " + event.getClass().getName());
    }

    /**
     * Whether {@code event} is of {@code wanted}. The hold events (a request hold's resolution, a withheld response and its release)
     * are outside this closed vocabulary: they are waited for through {@code FaultHandle.waitResolved}, and they simply are not any of
     * its types, so a type filter never matches one and never fails on one (a wait for a connection close in a session that holds
     * responses must not be defeated by the holds it also contains).
     */
    private static boolean isOfType(ScenarioEvent event, Type wanted) {
        if (event instanceof ScenarioEvent.RequestHoldResolved
                || event instanceof ScenarioEvent.ResponseWithheld
                || event instanceof ScenarioEvent.ResponseReleased) {
            return false;
        }
        return typeOf(event) == wanted;
    }

    /** Whether {@code event} satisfies every filter present. */
    public boolean matches(ScenarioEvent event) {
        if (type.isPresent() && !isOfType(event, type.get())) {
            return false;
        }
        if (request.isPresent() && !request.equals(requestOf(event))) {
            return false;
        }
        if (rule.isPresent() && !rule.equals(ruleOf(event))) {
            return false;
        }
        if (causedBy.isPresent() && !causedBy.equals(event.causedBy())) {
            return false;
        }
        if (api.isPresent()) {
            return event instanceof ScenarioEvent.RequestObserved observed && observed.api().equals(api.get());
        }
        return true;
    }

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
        return Optional.empty();
    }

    private static Optional<RuleId> ruleOf(ScenarioEvent event) {
        if (event instanceof ScenarioEvent.RuleArmed e) {
            return Optional.of(e.ruleId());
        }
        if (event instanceof ScenarioEvent.RuleMatched e) {
            return Optional.of(e.ruleId());
        }
        if (event instanceof ScenarioEvent.FaultApplied e) {
            return Optional.of(e.ruleId());
        }
        if (event instanceof ScenarioEvent.ConnectionStalled e) {
            return Optional.of(e.ruleId());
        }
        return Optional.empty();
    }
}
