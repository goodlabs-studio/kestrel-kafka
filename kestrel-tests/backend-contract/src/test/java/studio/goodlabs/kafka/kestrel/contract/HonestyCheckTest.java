// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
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
        // The atomic guarantee has no contract yet, so it cannot be advertised even by a class that runs every contract.
        assertThat(HonestyCheck.violations(
                        claiming(StateWitnessContract.ATOMIC), RunsFaultArmingContract.class))
                .anySatisfy(violation -> assertThat(violation)
                        .contains("state.guarantee.atomic-at-frontier", "no contract is registered"));
    }

    @Test
    void aFaultCapabilityOfTheQualifiedFamilyIsProvenByTheFaultExecutionContractAndNoOther() {
        var id = new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.before-apply.error.api-0.code-7");

        assertThat(HonestyCheck.violations(claiming(id), RunsFaultArmingContract.class))
                .singleElement()
                .asString()
                .contains("fault.before-apply.error.api-0.code-7", "does not implement FaultExecutionContract");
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

    private abstract static class RunsTopicsContract implements TopicsContract {}

    @Test
    void aMutationKindAdvertisedWithoutTheGeneralCapabilityIsAViolationEvenWhenItsContractIsRun() {
        assertThat(HonestyCheck.violations(claiming(TopicsContract.DELETE_TOPIC), RunsTopicsContract.class))
                .singleElement()
                .asString()
                .contains("cluster.mutation.delete-topic", "without 'cluster.mutation'");
    }

    @Test
    void aMutationKindWithTheGeneralCapabilityAndItsContractsIsAccepted() {
        abstract class RunsBoth implements TopicsContract, MutationCapabilityContract {}

        assertThat(HonestyCheck.violations(
                        claiming(CoreCapabilities.CLUSTER_MUTATION, TopicsContract.DELETE_TOPIC), RunsBoth.class))
                .isEmpty();
    }

    private abstract static class RunsObservationContracts implements ObservationContract, RuleArmedEventContract {}

    @Test
    void anEventTypeAdvertisedWithoutObservationIsAViolation() {
        assertThat(HonestyCheck.violations(
                        claiming(ObservationCapabilities.RULE_ARMED), RunsObservationContracts.class))
                .singleElement()
                .asString()
                .contains("observation.event.rule-armed", "without 'observation.events'");
    }

    @Test
    void advertisingAnEventTypeWithoutRunningItsContractIsAViolation() {
        assertThat(HonestyCheck.violations(
                        claiming(CoreCapabilities.OBSERVATION, ObservationCapabilities.RESPONSE_WRITTEN),
                        RunsObservationContracts.class))
                .singleElement()
                .asString()
                .contains("observation.event.response-written", "does not implement ResponseWrittenEventContract");
    }

    @Test
    void observationAndItsEventContractsCanNowBeAdvertisedWhenTheyAreRun() {
        assertThat(HonestyCheck.violations(
                        claiming(CoreCapabilities.OBSERVATION, ObservationCapabilities.RULE_ARMED),
                        RunsObservationContracts.class))
                .isEmpty();
    }
}
