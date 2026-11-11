package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Proves the honesty check itself catches a backend that advertises more than it has proven. */
class HonestyCheckTest {

    /** A backend that claims capabilities but otherwise behaves like the stub. */
    private static ClusterBackend claiming(studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId... claimed) {
        InMemoryBackend delegate = new InMemoryBackend();
        return new ClusterBackend() {
            @Override
            public BackendCapabilities capabilities() {
                return BackendCapabilities.of(claimed);
            }

            @Override
            public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
                return delegate.preflight(spec, required);
            }

            @Override
            public ClusterSession start(ClusterSpecification spec) {
                return delegate.start(spec);
            }
        };
    }

    private static final class RunsNoCapabilityContract {}

    private abstract static class RunsFaultArmingContract implements FaultArmingContract {}

    @Test
    void advertisingACapabilityWithoutRunningItsContractIsAViolation() {
        assertThat(HonestyCheck.violations(claiming(CoreCapabilities.FAULT_ARMING), RunsNoCapabilityContract.class))
                .singleElement()
                .asString()
                .contains("fault.arming", "does not implement FaultArmingContract");
    }

    @Test
    void advertisingACapabilityWithNoRegisteredContractIsAViolation() {
        // Observation has no contract yet, so it cannot be advertised even by a class that runs every contract.
        assertThat(HonestyCheck.violations(claiming(CoreCapabilities.OBSERVATION), RunsFaultArmingContract.class))
                .singleElement()
                .asString()
                .contains("observation.events", "no contract is registered");
    }

    @Test
    void runningTheRegisteredContractSatisfiesTheCheck() {
        assertThat(HonestyCheck.violations(claiming(CoreCapabilities.FAULT_ARMING), RunsFaultArmingContract.class))
                .isEmpty();
    }

    @Test
    void aBackendAdvertisingNothingHasNothingToProve() {
        assertThat(HonestyCheck.violations(new InMemoryBackend(), RunsNoCapabilityContract.class))
                .isEmpty();
    }
}
