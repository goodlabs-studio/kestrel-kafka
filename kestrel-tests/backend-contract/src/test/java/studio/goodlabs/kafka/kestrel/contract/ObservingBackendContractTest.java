// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import java.util.Optional;
import java.util.Set;

/** A backend that advertises all of observation passes every contract, and the honesty check. */
class ObservingBackendContractTest implements CoreBackendContract, HonestyContract, FaultArmingContract,
        ObservationContract, RuleArmedEventContract, RequestObservedEventContract, RuleMatchedEventContract,
        FaultAppliedEventContract, ResponseWrittenEventContract, ConnectionClosedEventContract,
        ProducerIdentityContract,
        FetchSessionContract,
        GroupMemberContract,
        CoordinatorKeysContract,
        RequestGroupsContract,
        RequestTopicsContract,
        ProduceAcksContract,
        ProduceCompressionContract,
        EndTxnCommitContract,
        ResponseErrorsContract,
        FrameBytesContract,
        ConnectionIdentityContract,
        RuleArmingContract,
        StateWitnessContract,
        OffsetCommitFaultContract,
        HoldContract,
        RetainedResponseContract,
        ConnectionFaultContract,
        TransactionVisibilityContract {

    private static final int RETENTION = 64;

    /**
     * Time is the test's: every bound of the double (a stall, a hold, a retention, a transaction) is on a clock that moves only when
     * a client waits on it, so no contract here waits for a bound of real time. The same contracts pass in real time against the
     * real sidecar (the kfake backend test), which is where elapsed real time is the thing being verified.
     */
    private final studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource time =
            new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource();

    private final ObservingBackend backend = new ObservingBackend(
                    retentionCapabilities(), RETENTION, ObservingBackend.Flaw.NONE)
            .withVirtualTime(time);

    @org.junit.jupiter.api.AfterEach
    void nothingOutlivesTheTest() {
        backend.assertNoOutstandingVirtualWork();
    }

    /** Everything the double does, and the retention of a response across a peer close, which a test class proves by implementing its contract. */
    static Set<CapabilityId> retentionCapabilities() {
        Set<CapabilityId> all = new java.util.HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        all.addAll(ObservingBackend.ALL_RETENTION);
        return all;
    }

    @Override
    public Optional<RetentionTraffic> retentionTraffic() {
        return Optional.of(backend.retentionTraffic());
    }

    @Override
    public Optional<HoldTraffic> holdTraffic() {
        return Optional.of(backend.holdTraffic());
    }

    @Override
    public Optional<TransactionVisibilityTraffic> transactionVisibilityTraffic() {
        return Optional.of(backend.transactionVisibilityTraffic());
    }

    @Override
    public Optional<ConnectionTraffic> connectionTraffic() {
        return Optional.of(backend.connectionTraffic());
    }

    @Override
    public Optional<StateTraffic> stateTraffic() {
        return Optional.of(backend.stateTraffic());
    }

    @Override
    public Optional<OffsetCommitTraffic> offsetCommitTraffic() {
        return Optional.of(backend.offsetCommitTraffic());
    }

    @Override
    public ClusterBackend createBackend() {
        return backend;
    }

    @Override
    public int observationRetention() {
        return RETENTION;
    }

    @Override
    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(backend.traffic());
    }
}

/**
 * A backend with no response or connection instrumentation advertises only what it can show, and
 * so is not asked for the contracts of the event types it leaves out. Arming without observation is
 * covered by {@link InMemoryStubContractTest} and {@link ArmingOnlyContractTest}.
 */
class PartialObservingBackendContractTest implements CoreBackendContract, HonestyContract, FaultArmingContract,
        ObservationContract, RuleArmedEventContract, RequestObservedEventContract, RuleMatchedEventContract,
        ConnectionIdentityContract {

    private static final int RETENTION = 8;

    private final ObservingBackend backend = new ObservingBackend(
            Set.<CapabilityId>of(
                    CoreCapabilities.FAULT_ARMING,
                    CoreCapabilities.OBSERVATION,
                    ObservationCapabilities.RULE_ARMED,
                    ObservationCapabilities.REQUEST_OBSERVED,
                    ObservationCapabilities.RULE_MATCHED),
            RETENTION,
            ObservingBackend.Flaw.NONE);

    @Override
    public ClusterBackend createBackend() {
        return backend;
    }

    @Override
    public int observationRetention() {
        return RETENTION;
    }

    @Override
    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(backend.traffic());
    }
}

/** Arming without observation is legal (ADR-0006): arm acknowledges and returns no cursor, and subscribing is rejected. */
class ArmingOnlyContractTest implements CoreBackendContract, HonestyContract, FaultArmingContract {

    private final ObservingBackend backend = new ObservingBackend(
            Set.<CapabilityId>of(CoreCapabilities.FAULT_ARMING), 8, ObservingBackend.Flaw.NONE);

    @Override
    public ClusterBackend createBackend() {
        return backend;
    }
}

/**
 * Observation is independent of fault injection (ADR-0006): a backend that records ordinary requests,
 * responses and closed connections but supports no fault arming advertises exactly that, and is
 * held to the observation contracts without being asked to arm anything.
 */
class ObservationWithoutArmingContractTest implements CoreBackendContract, HonestyContract, ObservationContract,
        RequestObservedEventContract, ResponseWrittenEventContract, ConnectionClosedEventContract {

    private static final int RETENTION = 8;

    private final ObservingBackend backend = new ObservingBackend(
            Set.<CapabilityId>of(
                    CoreCapabilities.OBSERVATION,
                    ObservationCapabilities.REQUEST_OBSERVED,
                    ObservationCapabilities.RESPONSE_WRITTEN,
                    ObservationCapabilities.CONNECTION_CLOSED),
            RETENTION,
            ObservingBackend.Flaw.NONE);

    @Override
    public ClusterBackend createBackend() {
        return backend;
    }

    @Override
    public int observationRetention() {
        return RETENTION;
    }

    @Override
    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(backend.traffic());
    }
}

/**
 * The same backend, delivering to subscribers from another thread after a delay, as one behind a
 * control protocol would. The contracts must pass without assuming delivery is synchronous.
 */
class AsynchronousObservingBackendContractTest implements CoreBackendContract, HonestyContract, FaultArmingContract,
        ObservationContract, RuleArmedEventContract, RequestObservedEventContract, RuleMatchedEventContract,
        FaultAppliedEventContract, ResponseWrittenEventContract, ConnectionClosedEventContract,
        ProducerIdentityContract,
        FetchSessionContract,
        GroupMemberContract,
        CoordinatorKeysContract,
        RequestGroupsContract,
        RequestTopicsContract,
        ProduceAcksContract,
        ProduceCompressionContract,
        EndTxnCommitContract,
        ResponseErrorsContract,
        FrameBytesContract,
        ConnectionIdentityContract,
        StateWitnessContract {

    private static final int RETENTION = 16;

    private final ObservingBackend backend = new ObservingBackend(
            ObservingBackend.ALL_OBSERVATION_AND_STATE, RETENTION, ObservingBackend.Flaw.NONE, true);

    @Override
    public Optional<StateTraffic> stateTraffic() {
        return Optional.of(backend.stateTraffic());
    }

    @Override
    public ClusterBackend createBackend() {
        return backend;
    }

    @Override
    public int observationRetention() {
        return RETENTION;
    }

    @Override
    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(backend.traffic());
    }
}

/**
 * A backend that reads committed offsets and nothing else, and gives no ordering, advertises exactly that: it
 * is held to the contract of what it advertises, and must refuse the other kinds and the guarantee.
 */
class CommittedOffsetsOnlyStateContractTest implements CoreBackendContract, HonestyContract, StateWitnessContract,
        ObservationContract, RequestObservedEventContract {

    private static final int RETENTION = 8;

    private final ObservingBackend backend = new ObservingBackend(
            Set.<CapabilityId>of(
                    CoreCapabilities.OBSERVATION,
                    ObservationCapabilities.REQUEST_OBSERVED,
                    CoreCapabilities.STATE_INSPECTION,
                    StateWitnessContract.COMMITTED),
            RETENTION,
            ObservingBackend.Flaw.NONE);

    @Override
    public ClusterBackend createBackend() {
        return backend;
    }

    @Override
    public int observationRetention() {
        return RETENTION;
    }

    @Override
    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(backend.traffic());
    }

    @Override
    public Optional<StateTraffic> stateTraffic() {
        return Optional.of(backend.stateTraffic());
    }
}
