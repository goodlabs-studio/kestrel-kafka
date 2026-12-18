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
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }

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
    void aTopicSelectorIsProvenByTheContractThatDrivesItAndNotByTheGenericFaultExecutionContract() {
        for (int api : new int[] {19, 20, 37}) {
            assertThat(ContractRegistry.contractFor(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.match.api-" + api + ".topic")))
                    .as("the administration topic selector of api %d", api)
                    .contains(AdminFaultContract.class);
        }
        assertThat(ContractRegistry.contractFor(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.match.api-3.topic"))).contains(ResponsePatchContract.class);
    }

    private abstract static class RunsFaultExecutionContract implements FaultExecutionContract {}

    @Test
    void aBackendThatAdvertisesAnAdministrationTopicSelectorWithoutRunningItsContractIsAViolation() {
        var selector = new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.match.api-19.topic");

        assertThat(HonestyCheck.violations(claiming(selector), RunsFaultExecutionContract.class))
                .as("the generic fault execution contract does not prove the selector: AdminFaultContract must have run")
                .singleElement()
                .asString()
                .contains("fault.match.api-19.topic", "does not implement AdminFaultContract");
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
