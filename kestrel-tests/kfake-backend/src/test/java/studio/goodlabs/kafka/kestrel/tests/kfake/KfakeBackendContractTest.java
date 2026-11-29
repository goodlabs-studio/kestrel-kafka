// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.contract.AfterApplyFaultContract;
import studio.goodlabs.kafka.kestrel.contract.BrokerLifecycleContract;
import studio.goodlabs.kafka.kestrel.contract.ClusterMutationContract;
import studio.goodlabs.kafka.kestrel.contract.CoordinatorDiscoveryFaultContract;
import studio.goodlabs.kafka.kestrel.contract.CoordinatorRehashContract;
import studio.goodlabs.kafka.kestrel.contract.FetchFaultContract;
import studio.goodlabs.kafka.kestrel.contract.GroupJoinFaultContract;
import studio.goodlabs.kafka.kestrel.contract.GroupStateContract;
import studio.goodlabs.kafka.kestrel.contract.InitProducerIdFaultContract;
import studio.goodlabs.kafka.kestrel.contract.TransactionFaultContract;
import studio.goodlabs.kafka.kestrel.contract.HeartbeatFaultContract;
import studio.goodlabs.kafka.kestrel.contract.ListOffsetsFaultContract;
import studio.goodlabs.kafka.kestrel.contract.LogStartContract;
import studio.goodlabs.kafka.kestrel.contract.OffsetFetchFaultContract;
import studio.goodlabs.kafka.kestrel.contract.ConnectionClosedEventContract;
import studio.goodlabs.kafka.kestrel.contract.ConnectionFaultContract;
import studio.goodlabs.kafka.kestrel.contract.ConnectionTraffic;
import studio.goodlabs.kafka.kestrel.contract.ResponseWrittenEventContract;
import studio.goodlabs.kafka.kestrel.contract.CoreBackendContract;
import studio.goodlabs.kafka.kestrel.contract.EndpointsContract;
import studio.goodlabs.kafka.kestrel.contract.TopicsContract;
import studio.goodlabs.kafka.kestrel.contract.FaultAppliedEventContract;
import studio.goodlabs.kafka.kestrel.contract.FaultArmingContract;
import studio.goodlabs.kafka.kestrel.contract.FaultExecutionContract;
import studio.goodlabs.kafka.kestrel.contract.HoldContract;
import studio.goodlabs.kafka.kestrel.contract.HoldTraffic;
import studio.goodlabs.kafka.kestrel.contract.HonestyContract;
import studio.goodlabs.kafka.kestrel.contract.MutationCapabilityContract;
import studio.goodlabs.kafka.kestrel.contract.ObservationContract;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic;
import studio.goodlabs.kafka.kestrel.contract.OffsetCommitFaultContract;
import studio.goodlabs.kafka.kestrel.contract.OffsetCommitTraffic;
import studio.goodlabs.kafka.kestrel.contract.FetchSessionContract;
import studio.goodlabs.kafka.kestrel.contract.ConnectionIdentityContract;
import studio.goodlabs.kafka.kestrel.contract.FrameBytesContract;
import studio.goodlabs.kafka.kestrel.contract.CoordinatorKeysContract;
import studio.goodlabs.kafka.kestrel.contract.EndTxnCommitContract;
import studio.goodlabs.kafka.kestrel.contract.GroupMemberContract;
import studio.goodlabs.kafka.kestrel.contract.ProduceAcksContract;
import studio.goodlabs.kafka.kestrel.contract.ProduceCompressionContract;
import studio.goodlabs.kafka.kestrel.contract.RequestGroupsContract;
import studio.goodlabs.kafka.kestrel.contract.RequestTopicsContract;
import studio.goodlabs.kafka.kestrel.contract.ProducerIdentityContract;
import studio.goodlabs.kafka.kestrel.contract.ResponseErrorsContract;
import studio.goodlabs.kafka.kestrel.contract.RequestObservedEventContract;
import studio.goodlabs.kafka.kestrel.contract.RuleArmedEventContract;
import studio.goodlabs.kafka.kestrel.contract.RuleArmingContract;
import studio.goodlabs.kafka.kestrel.contract.RuleMatchedEventContract;
import studio.goodlabs.kafka.kestrel.contract.StateTraffic;
import studio.goodlabs.kafka.kestrel.contract.TopicIncarnationContract;
import studio.goodlabs.kafka.kestrel.contract.StateWitnessContract;

/**
 * The production kfake backend against the whole backend contract suite: the sidecar is a real
 * process, reached through the gRPC adapter, and the requests that cause events are made by an
 * unmodified Apache Kafka client. It implements exactly the contracts for what the backend advertises,
 * and the honesty contract fails if that ever stops being true.
 *
 * <p>The transport view (#45) is proven here too: {@code ResponseWrittenEventContract},
 * {@code ConnectionClosedEventContract} and {@code AfterApplyFaultContract}, which reads the log to
 * show that a request whose acknowledgment was lost was applied. What the backend still cannot do,
 * {@link #theBackendDoesNotAdvertiseWhatItCannotRecord} keeps it from advertising.
 */
class KfakeBackendContractTest
        implements CoreBackendContract,
                HonestyContract,
                FaultArmingContract,
                FaultExecutionContract,
                MutationCapabilityContract,
                BrokerLifecycleContract,
                studio.goodlabs.kafka.kestrel.contract.BrokerAvailabilityContract,
                studio.goodlabs.kafka.kestrel.contract.CloseBrokerConnectionsContract,
                studio.goodlabs.kafka.kestrel.contract.MutationTriggerContract,
                studio.goodlabs.kafka.kestrel.contract.PartialErrorContract,
                studio.goodlabs.kafka.kestrel.contract.ApiCeilingContract,
                studio.goodlabs.kafka.kestrel.contract.AdvertisedHostContract,
                studio.goodlabs.kafka.kestrel.contract.ScramRotationContract,
                studio.goodlabs.kafka.kestrel.contract.ControllerContract,
                studio.goodlabs.kafka.kestrel.contract.RuleLifetimeContract,
                studio.goodlabs.kafka.kestrel.contract.TopicLimitContract,
                studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract,
                studio.goodlabs.kafka.kestrel.contract.ResponseSnapshotContract,
                studio.goodlabs.kafka.kestrel.contract.FrameCorruptionContract,
                ClusterMutationContract,
                LogStartContract,
                GroupStateContract,
                CoordinatorDiscoveryFaultContract,
                OffsetFetchFaultContract,
                ListOffsetsFaultContract,
                HeartbeatFaultContract,
                GroupJoinFaultContract,
                InitProducerIdFaultContract,
                TransactionFaultContract,
                FetchFaultContract,
                studio.goodlabs.kafka.kestrel.contract.AdminFaultContract,
                TopicIncarnationContract,
                CoordinatorRehashContract,
                studio.goodlabs.kafka.kestrel.contract.CoordinatorMoveContract,
                studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract,
                studio.goodlabs.kafka.kestrel.contract.BrokerPredicateContract,
                studio.goodlabs.kafka.kestrel.contract.PendingRequestContract,
                EndpointsContract,
                TopicsContract,
                ObservationContract,
                RuleArmedEventContract,
                RequestObservedEventContract,
                RuleMatchedEventContract,
                RuleArmingContract,
                FaultAppliedEventContract,
                ResponseWrittenEventContract,
                ConnectionClosedEventContract,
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
                AfterApplyFaultContract,
                OffsetCommitFaultContract,
                HoldContract,
                studio.goodlabs.kafka.kestrel.contract.RetainedResponseContract,
                studio.goodlabs.kafka.kestrel.contract.ReadHoldContract,
                studio.goodlabs.kafka.kestrel.contract.FollowerFetchContract,
                studio.goodlabs.kafka.kestrel.contract.CompactionContract,
                ConnectionFaultContract,
                studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract,
                studio.goodlabs.kafka.kestrel.contract.TransactionStateContract,
                studio.goodlabs.kafka.kestrel.contract.TlsContract,
                studio.goodlabs.kafka.kestrel.contract.TransactionAmbiguityContract,
                studio.goodlabs.kafka.kestrel.contract.GroupLifecycleContract,
                studio.goodlabs.kafka.kestrel.contract.TopologyContract,
                studio.goodlabs.kafka.kestrel.contract.SecurityContract,
                StateWitnessContract {

    /** The observation contracts evict events to prove strict replay, so the retention is small. */
    private static final int RETENTION = 64; // above the events any one contract produces, so a lagging subscriber is a defect and not the test's premise

    private static SidecarProcess sidecar;

    private KafkaTraffic traffic;

    @BeforeAll
    static void startSidecar() {
        sidecar = new SidecarProcess(RETENTION);
    }

    @AfterAll
    static void stopSidecar() {
        sidecar.close();
    }

    @AfterEach
    void closeTraffic() {
        if (traffic != null) {
            traffic.close();
        }
    }

    @Override
    public ClusterBackend createBackend() {
        return GrpcClusterBackend.connect(sidecar.channel());
    }

    private KafkaTraffic traffic() {
        if (traffic == null) {
            traffic = new KafkaTraffic(sidecar);
        }
        return traffic;
    }

    @Override
    public Optional<StateTraffic> stateTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<StateTraffic> logStartTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<CoordinatorDiscoveryFaultContract.CoordinatorDiscoveryTraffic> coordinatorDiscoveryTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<StateTraffic> incarnationTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<TopicIncarnationContract.PositionedReads> positionedReads() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<FetchFaultContract.FetchTraffic> fetchTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.AdminFaultContract.AdminTraffic> adminTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<TransactionFaultContract.TransactionTraffic> transactionTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<InitProducerIdFaultContract.InitProducerIdTraffic> initProducerIdTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<HeartbeatFaultContract.HeartbeatTraffic> groupJoinTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<HeartbeatFaultContract.HeartbeatTraffic> heartbeatTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<ListOffsetsFaultContract.ListOffsetsTraffic> listOffsetsTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<OffsetFetchFaultContract.OffsetFetchTraffic> offsetFetchTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.TransactionVisibilityTraffic> transactionVisibilityTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.TransactionStateContract.TransactionStateTraffic> transactionStateTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<GroupStateContract.GroupMembershipTraffic> groupMembershipTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<CoordinatorRehashContract.CoordinatorView> coordinatorView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<CoordinatorRehashContract.CoordinatorView> moveCoordinatorView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.RawErrorTraffic> rawErrorTraffic() {
        return Optional.of(new studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.RawErrorTraffic() {
            @Override
            public int joinGroup(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, String group) {
                return NativeProduceProbe.joinGroupError(session.bootstrapEndpoints().addresses().get(0), group);
            }

            @Override
            public int offsetCommit(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, String group) {
                return NativeProduceProbe.commitCodes(session.bootstrapEndpoints().addresses().get(0), "contract-topic", group, 7L).get(0);
            }

            @Override
            public int fetch(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return NativeProduceProbe.fetchError(session.bootstrapEndpoints().addresses().get(0), "contract-topic", 0);
            }

            @Override
            public java.util.List<studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.InitProducerIdAnswer> initProducerIdTwice(
                    studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return NativeProduceProbe.initProducerIdTwice(session.bootstrapEndpoints().addresses().get(0),
                        studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.INITPID_FIRST_CORRELATION);
            }

            @Override
            public long lastRecordedSequence(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return traffic().lastRecordedSequence(session);
            }
        });
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.BrokerPredicateContract.BrokerTraffic> brokerTraffic() {
        return Optional.of(new studio.goodlabs.kafka.kestrel.contract.BrokerPredicateContract.BrokerTraffic() {
            @Override
            public int fetch(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return NativeProduceProbe.fetchError(session.bootstrapEndpoints().addresses().get(broker), "contract-topic", 0);
            }

            @Override
            public int produce(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return NativeProduceProbe.errorCode(session.bootstrapEndpoints().addresses().get(broker), "contract-topic", 0).orElse(0);
            }

            @Override
            public int findCoordinator(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return NativePatchProbe.findCoordinatorError(session.bootstrapEndpoints().addresses().get(broker), "contract-group");
            }

            @Override
            public long lastRecordedSequence(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return traffic().lastRecordedSequence(session);
            }
        });
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.PendingRequestContract.PendingTraffic> pendingTraffic() {
        return Optional.of(new studio.goodlabs.kafka.kestrel.contract.PendingRequestContract.PendingTraffic() {
            @Override
            public studio.goodlabs.kafka.kestrel.contract.PendingRequestContract.PendingFetch startFetch(
                    studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                var answer = NativeProduceProbe.startFetch(session.bootstrapEndpoints().addresses().get(0), "contract-topic");
                return timeout -> {
                    try {
                        return answer.get(timeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
                    } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
                        throw new AssertionError("the Fetch was not answered", e);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                };
            }

            @Override
            public void produceOne(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                NativeProduceProbe.produceCodes(session.bootstrapEndpoints().addresses().get(0), "contract-topic", 0);
            }
        });
    }

    @Override
    public boolean composesErrorAndPatch() {
        return true;
    }

    @Override
    public Optional<OffsetCommitTraffic> offsetCommitTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.FollowerFetchContract.FollowerView> followerView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.CompactionContract.CompactionTraffic> compactionTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.ReadHoldContract.ReadHoldTraffic> readHoldTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.RetentionTraffic> retentionTraffic() {
        return Optional.of(new RawRetentionTraffic());
    }

    @Override
    public int retentionRaceRounds() {
        return 200;
    }

    @Override
    public Optional<HoldTraffic> holdTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<ConnectionTraffic> connectionTraffic() {
        return Optional.of(new RawConnectionTraffic());
    }

    @Override
    public Optional<LeaderView> topologyLeaderView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<CoordinatorView> topologyCoordinatorView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<GroupLifecycleTraffic> groupLifecycleTraffic() {
        return Optional.of(new GroupLifecycleKafkaTraffic());
    }

    @Override
    public Optional<SecurityClient> securityClient() {
        return Optional.of(new SecurityKafkaClient());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.ReadHoldContract.ReadHoldTraffic> triggerTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<ControllerTraffic> controllerTraffic() {
        return Optional.of(new ControllerTraffic() {
            @Override
            public int controllerReportedBy(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return NativePatchProbe.controllerReportedBy(session.bootstrapEndpoints().addresses().get(broker));
            }

            @Override
            public int createTopicError(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker, String topic) {
                return NativePatchProbe.createTopicError(session.bootstrapEndpoints().addresses().get(broker), topic);
            }
        });
    }

    @Override
    public Optional<ScramTraffic> scramTraffic() {
        return Optional.of(new ScramKafkaTraffic());
    }

    @Override
    public Optional<TlsClient> tlsClient() {
        return Optional.of(new TlsKafkaClient());
    }

    @Override
    public int observationRetention() {
        return RETENTION;
    }

    @Override
    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<LeaderView> leaderView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<BrokerView> brokerView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<TopicView> topicView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.FrameCorruptionContract.CorruptionTraffic> corruptionTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<PatchTraffic> patchTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<CoordinatorRehashContract.CoordinatorView> snapshotCoordinatorView() {
        // A request written by hand, whose answer no client follows or repairs.
        return Optional.of((session, group) ->
                NativePatchProbe.findCoordinatorNode(session.bootstrapEndpoints().addresses().get(0), group));
    }

    @Override
    public Optional<CoordinatorRehashContract.CoordinatorView> snapshotRepairingClientView() {
        // An unmodified admin client, which follows a stale coordinator, is told it is not one, and asks again.
        return Optional.of(traffic());
    }

    @Override
    public Optional<PatchTraffic> snapshotTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.PatchTraffic> advertisedHostTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<ApiVersionsTraffic> advertisedHostLiveness() {
        return Optional.of(new RawApiVersionsTraffic());
    }

    @Override
    public Optional<ApiVersionsTraffic> apiVersionsTraffic() {
        return Optional.of(new RawApiVersionsTraffic());
    }

    @Override
    public Optional<PartialErrorTraffic> partialErrorTraffic() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<MembershipView> membershipView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<MembershipView> availabilityMembershipView() {
        return Optional.of(traffic());
    }

    @Override
    public Optional<ConnectionTraffic> closeConnectionsTraffic() {
        return Optional.of(new RawConnectionTraffic());
    }

    @Override
    public Optional<MembershipView> closeConnectionsMembershipView() {
        return Optional.of(traffic());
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
                .contains("state.read.group-state");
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
                        "state.read.log",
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
