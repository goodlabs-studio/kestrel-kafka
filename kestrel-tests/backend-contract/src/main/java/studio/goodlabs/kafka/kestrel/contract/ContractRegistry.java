package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import java.util.Map;
import java.util.Optional;

/**
 * Which contract a backend must pass for each capability it advertises. A capability with no
 * entry cannot be advertised yet: its contract has to be written first. Register new
 * contracts here as capabilities are introduced.
 */
public final class ContractRegistry {

    private static final Map<CapabilityId, Class<? extends BackendContractFixture>> CONTRACTS = Map.of(
            CoreCapabilities.FAULT_ARMING, FaultArmingContract.class,
            CoreCapabilities.OBSERVATION, ObservationContract.class,
            ObservationCapabilities.RULE_ARMED, RuleArmedEventContract.class,
            ObservationCapabilities.REQUEST_OBSERVED, RequestObservedEventContract.class,
            ObservationCapabilities.RULE_MATCHED, RuleMatchedEventContract.class,
            ObservationCapabilities.FAULT_APPLIED, FaultAppliedEventContract.class,
            ObservationCapabilities.RESPONSE_WRITTEN, ResponseWrittenEventContract.class,
            ObservationCapabilities.CONNECTION_CLOSED, ConnectionClosedEventContract.class);

    private ContractRegistry() {}

    public static Optional<Class<? extends BackendContractFixture>> contractFor(CapabilityId capability) {
        return Optional.ofNullable(CONTRACTS.get(capability));
    }
}
