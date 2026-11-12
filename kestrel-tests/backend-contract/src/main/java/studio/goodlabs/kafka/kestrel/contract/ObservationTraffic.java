package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;

/**
 * How a backend's test class makes the backend handle a real request, which the per-event
 * contracts need and the contract suite cannot do itself (it knows no Kafka client). A backend that
 * advertises an event type that arises from traffic must supply one; otherwise its contract fails,
 * because nothing else can show that it records the event.
 */
@FunctionalInterface
public interface ObservationTraffic {

    /**
     * Sends one Kafka request that the already armed {@code rule}'s selector matches (for example a
     * Produce to the rule's topic and partition), and returns once the backend has finished
     * handling it: the response was written, or the connection was closed.
     */
    void sendMatchingRequest(ClusterSession session, FaultRule rule);
}
