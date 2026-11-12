package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;

/**
 * The events a finished run observed, which a variant's runtime premises are checked against.
 * The step engine that knows when a run's trace is complete provides it; until one exists a
 * scenario with premises cannot be verified, and is {@code Unsupported} rather than passed.
 */
@FunctionalInterface
public interface PremiseTrace {

    List<ScenarioEvent> observed(ClusterSession session);
}
