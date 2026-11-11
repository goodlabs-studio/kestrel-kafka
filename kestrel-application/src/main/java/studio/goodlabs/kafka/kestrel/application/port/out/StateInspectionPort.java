package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;

/** Reads externally relevant cluster state. Capability: {@code CoreCapabilities.STATE_INSPECTION}. */
public interface StateInspectionPort {

    /**
     * @throws BackendError.CapabilityMissing if the session cannot answer this query
     */
    StateSnapshot snapshot(StateQuery query);
}
