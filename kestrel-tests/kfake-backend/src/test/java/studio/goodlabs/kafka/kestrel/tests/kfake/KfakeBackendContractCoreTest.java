// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.contract.HonestyCheck;
import studio.goodlabs.kafka.kestrel.contract.AdminFaultContract;
import studio.goodlabs.kafka.kestrel.contract.AfterApplyFaultContract;
import studio.goodlabs.kafka.kestrel.contract.ConnectionClosedEventContract;
import studio.goodlabs.kafka.kestrel.contract.ConnectionFaultContract;
import studio.goodlabs.kafka.kestrel.contract.CoreBackendContract;
import studio.goodlabs.kafka.kestrel.contract.EndTxnCommitContract;
import studio.goodlabs.kafka.kestrel.contract.FaultAppliedEventContract;
import studio.goodlabs.kafka.kestrel.contract.FaultMechanismContract;
import studio.goodlabs.kafka.kestrel.contract.MutationResultContract;
import studio.goodlabs.kafka.kestrel.contract.FaultArmingContract;
import studio.goodlabs.kafka.kestrel.contract.FaultExecutionContract;
import studio.goodlabs.kafka.kestrel.contract.FetchSessionContract;
import studio.goodlabs.kafka.kestrel.contract.HonestyContract;
import studio.goodlabs.kafka.kestrel.contract.InitProducerIdFaultContract;
import studio.goodlabs.kafka.kestrel.contract.ObservationContract;
import studio.goodlabs.kafka.kestrel.contract.PartialErrorContract;
import studio.goodlabs.kafka.kestrel.contract.ProduceAcksContract;
import studio.goodlabs.kafka.kestrel.contract.ProduceCompressionContract;
import studio.goodlabs.kafka.kestrel.contract.ProducerIdentityContract;
import studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract;
import studio.goodlabs.kafka.kestrel.contract.RequestObservedEventContract;
import studio.goodlabs.kafka.kestrel.contract.RequestTopicsContract;
import studio.goodlabs.kafka.kestrel.contract.ResponseErrorsContract;
import studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract;
import studio.goodlabs.kafka.kestrel.contract.ResponseSnapshotContract;
import studio.goodlabs.kafka.kestrel.contract.ResponseWrittenEventContract;
import studio.goodlabs.kafka.kestrel.contract.RuleArmedEventContract;
import studio.goodlabs.kafka.kestrel.contract.RuleMatchedEventContract;

/**
 * The core partition of the kfake backend contract suite (see {@link KfakeContractPartitions}): the core, fault arming and
 * execution, observation-event and request-detail contracts, which are quick, and what the backend advertises.
 *
 * <p>The production kfake backend is held to the whole backend contract suite: the sidecar is a real process, reached through
 * the gRPC adapter, and the requests that cause events are made by an unmodified Apache Kafka client. It implements exactly
 * the contracts for what the backend advertises, and the honesty contract fails if that ever stops being true. Honesty is
 * judged against the union of the partitions, never this class alone: {@code HonestyCheck} asks whether the test class
 * implements the contract of each advertised capability, and the contracts are spread over the partitions.
 *
 * <p>The transport view (#45) is proven by {@code ResponseWrittenEventContract}, {@code ConnectionClosedEventContract} and
 * {@code AfterApplyFaultContract}, which reads the log to show that a request whose acknowledgment was lost was applied.
 * What the backend still cannot do, {@link #theBackendDoesNotAdvertiseWhatItCannotRecord} keeps it from advertising.
 */
class KfakeBackendContractCoreTest extends KfakeContractPartition
        implements
        CoreBackendContract,
        HonestyContract,
        FaultArmingContract,
        FaultExecutionContract,
        AfterApplyFaultContract,
        ObservationContract,
        RuleArmedEventContract,
        RequestObservedEventContract,
        RuleMatchedEventContract,
        FaultAppliedEventContract,
        FaultMechanismContract,
        MutationResultContract,
        ResponseWrittenEventContract,
        ConnectionClosedEventContract,
        ConnectionFaultContract,
        PartialErrorContract,
        ResponsePatchContract,
        ResponseSnapshotContract,
        ResponseErrorsContract,
        ProducerIdentityContract,
        FetchSessionContract,
        ProduceAcksContract,
        ProduceCompressionContract,
        EndTxnCommitContract,
        RequestTopicsContract,
        AdminFaultContract,
        InitProducerIdFaultContract,
        RawErrorCodeContract {

    /** Every partition, as one class that implements all the contracts any of them does. */
    private static Class<?> suite() {
        return KfakeContractPartitions.unionOf(Set.copyOf(KfakeContractPartitions.ALL));
    }

    /**
     * Held to the whole suite: the capabilities the backend advertises each have their contract implemented by some partition.
     * {@code HonestyContract}'s own default asks this class alone, which implements only its own share.
     */
    @Override
    @Test
    public void everyAdvertisedCapabilityHasItsContractApplied() {
        org.assertj.core.api.Assertions.assertThat(HonestyCheck.violations(createBackend(), suite())).isEmpty();
    }

    /**
     * The honesty check cannot be satisfied by a subset of the partitions: with any one of them left out, the capabilities whose
     * contracts it holds are reported as advertised without their contract being applied.
     */
    @Test
    void theHonestyCheckFailsWhenAnyPartitionIsLeftOut() {
        for (Class<? extends KfakeContractPartition> omitted : KfakeContractPartitions.ALL) {
            var rest = new java.util.ArrayList<Class<?>>(KfakeContractPartitions.ALL);
            rest.remove(omitted);
            org.assertj.core.api.Assertions.assertThat(
                            HonestyCheck.violations(createBackend(), KfakeContractPartitions.unionOf(rest)))
                    .as("honesty judged without %s", omitted.getSimpleName())
                    .isNotEmpty();
        }
        org.assertj.core.api.Assertions.assertThat(HonestyCheck.violations(createBackend(), getClass()))
                .as("judged against this class alone, which is what HonestyContract's default would do")
                .isNotEmpty();
    }

    /**
     * kfake cannot grow a topic, elect another controller or restart a broker with its state (#90, #91, #121); the
     * sidecar makes a member broker unavailable or crashes it through its listener wrapper, and says so and a scenario that needs one is refused, never simulated.
     * {@code TopicsContract} and {@code BrokerLifecycleContract} prove the refusal; this keeps the
     * advertisement honest from the other side.
     */
    @org.junit.jupiter.api.Test
    void whatKfakeCannotDoOnTheTopologyIsNeitherAdvertisedNorSimulated() {
        var advertised = createBackend().capabilities().supported().stream().map(c -> c.value()).toList();
        org.assertj.core.api.Assertions.assertThat(advertised)
                .doesNotContain("cluster.mutation.expand-partitions")
                .noneMatch(id -> id.contains("restart") || id.contains("unavailable")
                        || id.contains("controller-election") || id.contains("elect"));
        try (var session = createBackend().start(sampleSpec().withBrokers(2))) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> session.mutations().execute(
                            new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.ExpandPartitions("x", 2)))
                    .isInstanceOf(studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing.class);
        }
    }

    /** D5b-08 and D1-07 are target capabilities of kfake: a positive claim, so refusing them is a failure here. */
    /** D4-01: a FindCoordinator error is a target of kfake, a positive claim. */
    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheFindCoordinatorErrorsAndTheGroupPredicate() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .contains("fault.before-apply.error.api-10.code-15", "fault.before-apply.error.api-10.code-30", "fault.match.api-10.group");
    }

    /** D5a-10: Fetch errors are a target of kfake, a positive claim. */
    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheFetchErrors() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .contains("fault.before-apply.error.api-1.code-1", "fault.before-apply.error.api-1.code-6",
                        "fault.before-apply.error.api-1.code-29");
    }

    /** D3-08: InitProducerId errors are a target of kfake, a positive claim. */
    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheInitProducerIdErrors() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .filteredOn(id -> id.contains(".error.api-22."))
                .as("the InitProducerId error cells the sidecar advertises are exactly the ones whose protocol contract (RawErrorCodeContract) is verified: before apply only, these four codes")
                .containsExactlyInAnyOrder(
                        "fault.before-apply.error.api-22.code-15", "fault.before-apply.error.api-22.code-31",
                        "fault.before-apply.error.api-22.code-51", "fault.before-apply.error.api-22.code-53");
    }

    /** What a backend does not advertise is refused when armed, naming exactly what is missing (the unsupported boundary of InitProducerId errors). */
    @org.junit.jupiter.api.Test
    void anInitProducerIdErrorOutsideTheAdvertisedBoundaryIsRefusedNamingTheMissingCell() {
        for (var rule : java.util.List.of(
                initProducerIdError(51, studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
                initProducerIdError(4242, studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY))) {
            var missing = new java.util.HashSet<>(studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities.required(rule));
            missing.removeAll(createBackend().capabilities().supported());
            org.assertj.core.api.Assertions.assertThat(missing).as("%s is not advertised", rule.id()).isNotEmpty();
            try (var session = createBackend().start(sampleSpec())) {
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> session.faults().arm(rule))
                        .isInstanceOfSatisfying(studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing.class,
                                e -> org.assertj.core.api.Assertions.assertThat(e.missing()).isEqualTo(missing));
            }
        }
    }

    private static studio.goodlabs.kafka.kestrel.domain.fault.FaultRule initProducerIdError(
            int code, studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase phase) {
        return new studio.goodlabs.kafka.kestrel.domain.fault.FaultRule(
                new studio.goodlabs.kafka.kestrel.domain.fault.RuleId("unsupported-" + code),
                new studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector(
                        studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(22), java.util.Optional.empty(), java.util.Optional.empty(),
                        java.util.Optional.empty(), new studio.goodlabs.kafka.kestrel.domain.fault.Occurrence(
                                1, studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope.CLUSTER)),
                phase, new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError(
                        studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(code)));
    }

    /** D3-09..12: the transaction API errors are targets of kfake, a positive claim. */
    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheTransactionApiErrors() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .contains("fault.before-apply.error.api-24.code-51", "fault.before-apply.error.api-25.code-15",
                        "fault.before-apply.error.api-26.code-90", "fault.before-apply.error.api-28.code-15");
    }

    /** D4-07: JoinGroup and SyncGroup errors are targets of kfake, a positive claim. */
    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheJoinGroupAndSyncGroupErrors() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .contains("fault.before-apply.error.api-11.code-15", "fault.before-apply.error.api-11.code-27",
                        "fault.before-apply.error.api-14.code-22", "fault.before-apply.error.api-14.code-27",
                        "fault.match.api-11.group", "fault.match.api-14.group");
    }

    /** D4-07: a Heartbeat error is a target of kfake, a positive claim. */
    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheHeartbeatErrorsAndTheGroupPredicate() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .contains("fault.before-apply.error.api-12.code-22", "fault.before-apply.error.api-12.code-25",
                        "fault.before-apply.error.api-12.code-27", "fault.match.api-12.group");
    }

    /** D5a-09: a ListOffsets error is a target of kfake, a positive claim. */
    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheListOffsetsErrors() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .contains("fault.before-apply.error.api-2.code-3", "fault.before-apply.error.api-2.code-6",
                        "fault.before-apply.error.api-2.code-29");
    }

    /** D4-12: an OffsetFetch error is a target of kfake, a positive claim. */
    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheOffsetFetchErrorsAndTheGroupPredicate() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .contains("fault.before-apply.error.api-9.code-15", "fault.before-apply.error.api-9.code-16",
                        "fault.before-apply.error.api-9.code-30", "fault.match.api-9.group");
    }

    /** D4-02 and D4-16: the group state witness is a target of kfake, a positive claim. */
    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheGroupStateWitness() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .contains("state.read.group-state", "state.read.log");
    }

    @org.junit.jupiter.api.Test
    void theBackendAdvertisesTheLogStartAdvanceAndTheGlobalCoordinatorRehash() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .contains("cluster.mutation.advance-log-start", "cluster.mutation.rehash-coordinators");
    }

    @org.junit.jupiter.api.Test
    void theBackendDoesNotAdvertiseWhatItCannotRecord() {
        var advertised = createBackend().capabilities();
        org.assertj.core.api.Assertions.assertThat(advertised.supported().stream().map(c -> c.value()))
                .doesNotContain(
                        "state.guarantee.atomic-at-frontier",
                        "fault.before-send.disconnect.api-0",
                        "fault.after-apply-before-response.error.api-0.code-3");
    }

    @org.junit.jupiter.api.Test
    void theBackendAdvertisesExactlyTheAmbiguousOutcomesItAnswersAfterApply() {
        org.assertj.core.api.Assertions.assertThat(createBackend().capabilities().supported().stream()
                        .map(c -> c.value())
                        .filter(id -> id.startsWith("fault.after-apply-before-response.error.")))
                .containsExactlyInAnyOrder(
                        "fault.after-apply-before-response.error.api-0.code-7",
                        "fault.after-apply-before-response.error.api-0.code-20",
                        "fault.after-apply-before-response.error.api-8.code-7");
    }
}
