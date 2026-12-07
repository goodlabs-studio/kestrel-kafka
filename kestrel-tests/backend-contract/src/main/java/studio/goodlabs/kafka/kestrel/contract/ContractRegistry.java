// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Which contract a backend must pass for each capability it advertises. A capability with no
 * entry cannot be advertised yet: its contract has to be written first. Register new
 * contracts here as capabilities are introduced.
 */
public final class ContractRegistry {

    private static final Map<CapabilityId, Class<? extends BackendContractFixture>> CONTRACTS = contracts();

    private static Map<CapabilityId, Class<? extends BackendContractFixture>> contracts() {
        Map<CapabilityId, Class<? extends BackendContractFixture>> contracts = new HashMap<>();
        contracts.put(CoreCapabilities.FAULT_ARMING, FaultArmingContract.class);
        contracts.put(CoreCapabilities.CLUSTER_MUTATION, MutationCapabilityContract.class);
        contracts.put(ClusterMutationContract.MOVE_LEADER, ClusterMutationContract.class);
        contracts.put(GroupStateContract.GROUP_STATE, GroupStateContract.class);
        contracts.put(LogStartContract.ADVANCE_LOG_START, LogStartContract.class);
        contracts.put(CoordinatorRehashContract.REHASH_COORDINATORS, CoordinatorRehashContract.class);
        contracts.put(CoordinatorMoveContract.MOVE_GROUP_COORDINATOR, CoordinatorMoveContract.class);
        contracts.put(CoordinatorMoveContract.MOVE_TRANSACTION_COORDINATOR, CoordinatorMoveContract.class);
        contracts.put(FollowerFetchContract.SET_FOLLOWERS, FollowerFetchContract.class);
        contracts.put(CompactionContract.COMPACT_LOGS, CompactionContract.class);
        contracts.put(CoreCapabilities.CLUSTER_ENDPOINTS, EndpointsContract.class);
        contracts.put(CoreCapabilities.CLUSTER_TLS, TlsContract.class);
        contracts.put(GroupLifecycleContract.PROTOCOL, GroupLifecycleContract.class);
        contracts.put(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.TOPIC_MAX_MESSAGE_BYTES, TopicLimitContract.class);
        contracts.put(RuleLifetimeContract.COUNTED, RuleLifetimeContract.class);
        contracts.put(RuleLifetimeContract.PERSISTENT, RuleLifetimeContract.class);
        contracts.put(ApiCeilingContract.SET_CEILING, ApiCeilingContract.class);
        contracts.put(AdvertisedHostContract.SET_ADVERTISED_HOST, AdvertisedHostContract.class);
        contracts.put(ScramRotationContract.CHANGE_SCRAM_CREDENTIAL, ScramRotationContract.class);
        contracts.put(ControllerContract.SET_CONTROLLER, ControllerContract.class);
        contracts.put(BrokerAvailabilityContract.SET_AVAILABILITY, BrokerAvailabilityContract.class);
        contracts.put(BrokerAvailabilityContract.CRASHED, BrokerAvailabilityContract.class);
        contracts.put(BrokerAvailabilityContract.CONNECTION_STATS, BrokerAvailabilityContract.class);
        contracts.put(CloseBrokerConnectionsContract.CLOSE_CONNECTIONS, CloseBrokerConnectionsContract.class);
        contracts.put(TransactionStateContract.TRANSACTION_STATE, TransactionStateContract.class);
        contracts.put(TopologyContract.TOPOLOGY, TopologyContract.class);
        contracts.put(TopologyContract.LEADER_EPOCH, TopologyContract.class);
        contracts.put(TopologyContract.TRANSACTION_COORDINATOR, TopologyContract.class);
        contracts.put(TopologyContract.SHARE_COORDINATOR, TopologyContract.class);
        contracts.put(TlsContract.TLS_HANDSHAKES, TlsContract.class);
        contracts.put(TlsContract.REPLACE_TLS_CERTIFICATE, TlsContract.class);
        for (studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism mechanism : studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism.values()) {
            contracts.put(mechanism.capability(), SecurityContract.class);
        }
        contracts.put(CoreCapabilities.CLUSTER_AUTHORISATION, SecurityContract.class);
        contracts.put(BrokerLifecycleContract.ADD_BROKER, BrokerLifecycleContract.class);
        contracts.put(BrokerLifecycleContract.ADD_BROKER_NEW_ENDPOINT, BrokerLifecycleContract.class);
        contracts.put(ObservationCapabilities.CONTROLLER_MOVED, BrokerLifecycleContract.class);
        contracts.put(BrokerLifecycleContract.REMOVE_BROKER, BrokerLifecycleContract.class);
        contracts.put(CoreCapabilities.TOPIC_CONFIG, TopicsContract.class);
        contracts.put(CoreCapabilities.TOPIC_AUTO_CREATE, TopicsContract.class);
        contracts.put(TopicsContract.CREATE_TOPIC, TopicsContract.class);
        contracts.put(TopicsContract.DELETE_TOPIC, TopicsContract.class);
        contracts.put(TopicsContract.EXPAND_PARTITIONS, TopicsContract.class);
        contracts.put(CoreCapabilities.STATE_INSPECTION, StateWitnessContract.class);
        contracts.put(StateWitnessContract.COMMITTED, StateWitnessContract.class);
        contracts.put(StateWitnessContract.PARTITION_OFFSETS, StateWitnessContract.class);
        contracts.put(StateWitnessContract.LOG, StateWitnessContract.class);
        contracts.put(StateWitnessContract.AT_LEAST, StateWitnessContract.class);
        contracts.put(TransactionVisibilityContract.LAST_STABLE_OFFSET, TransactionVisibilityContract.class);
        contracts.put(TransactionVisibilityContract.ISOLATION, TransactionVisibilityContract.class);
        contracts.put(CoreCapabilities.OBSERVATION, ObservationContract.class);
        contracts.put(ObservationCapabilities.RULE_ARMED, RuleArmedEventContract.class);
        contracts.put(ObservationCapabilities.REQUEST_OBSERVED, RequestObservedEventContract.class);
        contracts.put(ObservationCapabilities.RULE_MATCHED, RuleMatchedEventContract.class);
        contracts.put(ObservationCapabilities.FAULT_APPLIED, FaultAppliedEventContract.class);
        contracts.put(ObservationCapabilities.FAULT_MECHANISM, FaultMechanismContract.class);
        for (var kind : java.util.List.of(MutationResultContract.ADD_BROKER, MutationResultContract.REMOVE_BROKER, MutationResultContract.CREATE_TOPIC,
                MutationResultContract.DELETE_TOPIC, MutationResultContract.MOVE_LEADER)) contracts.put(kind, MutationResultContract.class);
        contracts.put(ObservationCapabilities.FAULT_ERROR_ORIGIN, FaultMechanismContract.class);
        contracts.put(ObservationCapabilities.RESPONSE_WRITTEN, ResponseWrittenEventContract.class);
        contracts.put(ObservationCapabilities.CONNECTION_CLOSED, ConnectionClosedEventContract.class);
        contracts.put(ObservationCapabilities.CONNECTION_STALLED, ConnectionFaultContract.class);
        contracts.put(ObservationCapabilities.RESPONSE_SNAPSHOT_ACQUIRED, ResponseSnapshotContract.class);
        contracts.put(ObservationCapabilities.CONTROLLER_REQUEST_DELEGATED, ControllerContract.class);
        contracts.put(ControllerContract.SET_FORWARDING, ControllerContract.class);
        contracts.put(ResponseSnapshotContract.ACQUIRE, ResponseSnapshotContract.class);
        contracts.put(ObservationCapabilities.REQUEST_HOLD_RESOLVED, HoldContract.class);
        contracts.put(ObservationCapabilities.RESPONSE_WITHHELD, HoldContract.class);
        contracts.put(ObservationCapabilities.RESPONSE_RELEASED, HoldContract.class);
        contracts.put(ObservationCapabilities.PRODUCER_IDENTITY, ProducerIdentityContract.class);
        contracts.put(ObservationCapabilities.FETCH_SESSION, FetchSessionContract.class);
        contracts.put(ObservationCapabilities.GROUP_MEMBER, GroupMemberContract.class);
        contracts.put(ObservationCapabilities.COORDINATOR_KEYS, CoordinatorKeysContract.class);
        contracts.put(ObservationCapabilities.GROUPS, RequestGroupsContract.class);
        contracts.put(ObservationCapabilities.TOPICS, RequestTopicsContract.class);
        contracts.put(ObservationCapabilities.PRODUCE_ACKS, ProduceAcksContract.class);
        contracts.put(ObservationCapabilities.PRODUCE_COMPRESSION, ProduceCompressionContract.class);
        contracts.put(ObservationCapabilities.END_TXN_COMMIT, EndTxnCommitContract.class);
        contracts.put(ObservationCapabilities.RESPONSE_ERRORS, ResponseErrorsContract.class);
        contracts.put(ObservationCapabilities.REQUEST_BYTES, FrameBytesContract.class);
        contracts.put(ObservationCapabilities.RESPONSE_BYTES, FrameBytesContract.class);
        contracts.put(ObservationCapabilities.RULE_ARMING, RuleArmingContract.class);
        contracts.put(ObservationCapabilities.REQUEST_CONNECTION, ConnectionIdentityContract.class);
        contracts.put(ObservationCapabilities.RESPONSE_CONNECTION, ConnectionIdentityContract.class);
        contracts.put(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, ConnectionIdentityContract.class);
        return Map.copyOf(contracts);
    }

    private ContractRegistry() {}

    /**
     * The contract for {@code capability}. The qualified fault ids ({@code fault.<phase>.error...},
     * {@code fault.<phase>.disconnect...}, {@code fault.observe...}) are a family built from phase,
     * API, action and error, so one contract covers every member and proves each id the backend
     * advertises. The family is never an open door: that contract fails for an id it cannot build a
     * rule from or cannot drive.
     */
    public static Optional<Class<? extends BackendContractFixture>> contractFor(CapabilityId capability) {
        if (RetainedResponseContract.isRetentionId(capability)) {
            return Optional.of(RetainedResponseContract.class);
        }
        if (PendingRequestContract.isPendingMatchId(capability)) {
            return Optional.of(PendingRequestContract.class);
        }
        if (BrokerPredicateContract.isBrokerMatchId(capability)) {
            return Optional.of(BrokerPredicateContract.class);
        }
        if (RawErrorCodeContract.isRawErrorId(capability)) {
            return Optional.of(RawErrorCodeContract.class);
        }
        if (ApiCeilingContract.HANDSHAKE_FAULT.matcher(capability.value()).matches()) {
            return Optional.of(ApiCeilingContract.class);
        }
        if (FrameCorruptionContract.isCorruptionId(capability)) {
            return Optional.of(FrameCorruptionContract.class);
        }
        if (ResponseSnapshotContract.isSnapshotId(capability)) {
            return Optional.of(ResponseSnapshotContract.class);
        }
        if (ResponsePatchContract.isPatchId(capability)) {
            return Optional.of(ResponsePatchContract.class);
        }
        if (PartialErrorContract.isPartialErrorId(capability)) {
            return Optional.of(PartialErrorContract.class);
        }
        if (MutationTriggerContract.isTriggerContractId(capability)) {
            return Optional.of(MutationTriggerContract.class);
        }
        if (ReadHoldContract.isReadHoldId(capability)) {
            return Optional.of(ReadHoldContract.class);
        }
        if (HoldContract.isHoldId(capability)) {
            return Optional.of(HoldContract.class);
        }
        if (ConnectionFaultContract.isConnectionFaultId(capability)) {
            return Optional.of(ConnectionFaultContract.class);
        }
        if (FetchFaultContract.isFetchId(capability)) {
            return Optional.of(FetchFaultContract.class);
        }
        if (AdminFaultContract.isAdminId(capability) || AdminFaultContract.isAdminTopicMatchId(capability)) {
            return Optional.of(AdminFaultContract.class);
        }
        if (ResponsePatchContract.isTopicMatchId(capability)) {
            return Optional.of(ResponsePatchContract.class);
        }
        if (TransactionFaultContract.isTransactionId(capability)) {
            return Optional.of(TransactionFaultContract.class);
        }
        if (GroupJoinFaultContract.isGroupJoinId(capability)) {
            return Optional.of(GroupJoinFaultContract.class);
        }
        if (HeartbeatFaultContract.isHeartbeatId(capability)) {
            return Optional.of(HeartbeatFaultContract.class);
        }
        if (ListOffsetsFaultContract.isListOffsetsId(capability)) {
            return Optional.of(ListOffsetsFaultContract.class);
        }
        if (OffsetFetchFaultContract.isOffsetFetchId(capability)) {
            return Optional.of(OffsetFetchFaultContract.class);
        }
        if (CoordinatorDiscoveryFaultContract.isFindCoordinatorId(capability)) {
            return Optional.of(CoordinatorDiscoveryFaultContract.class);
        }
        if (OffsetCommitFaultContract.isOffsetCommitId(capability)) {
            return Optional.of(OffsetCommitFaultContract.class);
        }
        if (TransactionAmbiguityContract.isEndTxnAfterApplyId(capability)) {
            return Optional.of(TransactionAmbiguityContract.class);
        }
        if (AfterApplyFaultContract.isAfterApplyId(capability) || AfterApplyFaultContract.isAfterApplyErrorId(capability)) {
            return Optional.of(AfterApplyFaultContract.class);
        }
        if (FaultExecutionContract.isFaultExecutionId(capability)) {
            return Optional.of(FaultExecutionContract.class);
        }
        return Optional.ofNullable(CONTRACTS.get(capability));
    }
}
