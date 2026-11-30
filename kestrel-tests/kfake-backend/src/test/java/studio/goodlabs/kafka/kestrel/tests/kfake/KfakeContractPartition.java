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
import studio.goodlabs.kafka.kestrel.contract.BackendContractFixture;
import studio.goodlabs.kafka.kestrel.contract.EndpointsContract;
import studio.goodlabs.kafka.kestrel.contract.TopicsContract;
import studio.goodlabs.kafka.kestrel.contract.FaultAppliedEventContract;
import studio.goodlabs.kafka.kestrel.contract.FaultArmingContract;
import studio.goodlabs.kafka.kestrel.contract.FaultExecutionContract;
import studio.goodlabs.kafka.kestrel.contract.HoldContract;
import studio.goodlabs.kafka.kestrel.contract.HoldTraffic;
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
import org.junit.jupiter.api.TestInstance;

/**
 * The fixture every partition of the kfake backend contract suite shares: one real sidecar process for the class (started
 * before its first test, stopped after its last, even when a test failed), reached through the gRPC adapter, and the
 * traffic suppliers that make an unmodified Apache Kafka client, or a hand-written request, cause what the contracts observe.
 *
 * <p>The partitions ({@link KfakeContractPartitions}) differ only in which contracts they implement, so each runs in its
 * own JVM fork with its own sidecar and nothing is shared across classes: the sidecar listens on 127.0.0.1:0, its
 * sessions are its own, and the only process-wide resource a contract names by number, the pinned broker ports of
 * {@code EndpointsContract} and {@code BrokerLifecycleContract}, is why those two live in one partition.
 *
 * <p>The suppliers are not marked {@code @Override}: this class implements no contract, so a partition inherits them over
 * the contract's default of no traffic. {@code KfakeContractCompletenessTest} fails if one of them overrides nothing
 * any more, so a renamed supplier cannot silently turn a contract into a skip.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class KfakeContractPartition implements BackendContractFixture {

    /** The observation contracts evict events to prove strict replay, so the retention is small. */
    static final int RETENTION = 64; // above the events any one contract produces, so a lagging subscriber is a defect and not the test's premise

    private SidecarProcess sidecar;

    private KafkaTraffic traffic;

    @BeforeAll
    void startSidecar() {
        sidecar = new SidecarProcess(RETENTION);
    }

    @AfterAll
    void stopSidecar() {
        if (sidecar != null) {
            sidecar.close();
        }
    }

    @AfterEach
    void closeTraffic() {
        if (traffic != null) {
            traffic.close();
            traffic = null;
        }
    }

    public ClusterBackend createBackend() {
        return GrpcClusterBackend.connect(sidecar.channel());
    }

    private KafkaTraffic traffic() {
        if (traffic == null) {
            traffic = new KafkaTraffic(sidecar);
        }
        return traffic;
    }

    public Optional<StateTraffic> stateTraffic() {
        return Optional.of(traffic());
    }

    public Optional<StateTraffic> logStartTraffic() {
        return Optional.of(traffic());
    }

    public Optional<CoordinatorDiscoveryFaultContract.CoordinatorDiscoveryTraffic> coordinatorDiscoveryTraffic() {
        return Optional.of(traffic());
    }

    public Optional<StateTraffic> incarnationTraffic() {
        return Optional.of(traffic());
    }

    public Optional<TopicIncarnationContract.PositionedReads> positionedReads() {
        return Optional.of(traffic());
    }

    public Optional<FetchFaultContract.FetchTraffic> fetchTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.AdminFaultContract.AdminTraffic> adminTraffic() {
        return Optional.of(traffic());
    }

    public Optional<TransactionFaultContract.TransactionTraffic> transactionTraffic() {
        return Optional.of(traffic());
    }

    public Optional<InitProducerIdFaultContract.InitProducerIdTraffic> initProducerIdTraffic() {
        return Optional.of(traffic());
    }

    public Optional<HeartbeatFaultContract.HeartbeatTraffic> groupJoinTraffic() {
        return Optional.of(traffic());
    }

    public Optional<HeartbeatFaultContract.HeartbeatTraffic> heartbeatTraffic() {
        return Optional.of(traffic());
    }

    public Optional<ListOffsetsFaultContract.ListOffsetsTraffic> listOffsetsTraffic() {
        return Optional.of(traffic());
    }

    public Optional<OffsetFetchFaultContract.OffsetFetchTraffic> offsetFetchTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.TransactionVisibilityTraffic> transactionVisibilityTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.TransactionStateContract.TransactionStateTraffic> transactionStateTraffic() {
        return Optional.of(traffic());
    }

    public Optional<GroupStateContract.GroupMembershipTraffic> groupMembershipTraffic() {
        return Optional.of(traffic());
    }

    public Optional<CoordinatorRehashContract.CoordinatorView> coordinatorView() {
        return Optional.of(traffic());
    }

    public Optional<CoordinatorRehashContract.CoordinatorView> moveCoordinatorView() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.RawErrorTraffic> rawErrorTraffic() {
        return Optional.of(new studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.RawErrorTraffic() {
            public int joinGroup(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, String group) {
                return NativeProduceProbe.joinGroupError(session.bootstrapEndpoints().addresses().get(0), group);
            }

            public int offsetCommit(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, String group) {
                return NativeProduceProbe.commitCodes(session.bootstrapEndpoints().addresses().get(0), "contract-topic", group, 7L).get(0);
            }

            public int fetch(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return NativeProduceProbe.fetchError(session.bootstrapEndpoints().addresses().get(0), "contract-topic", 0);
            }

            public java.util.List<studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.InitProducerIdAnswer> initProducerIdTwice(
                    studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return NativeProduceProbe.initProducerIdTwice(session.bootstrapEndpoints().addresses().get(0),
                        studio.goodlabs.kafka.kestrel.contract.RawErrorCodeContract.INITPID_FIRST_CORRELATION);
            }

            public long lastRecordedSequence(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return traffic().lastRecordedSequence(session);
            }
        });
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.BrokerPredicateContract.BrokerTraffic> brokerTraffic() {
        return Optional.of(new studio.goodlabs.kafka.kestrel.contract.BrokerPredicateContract.BrokerTraffic() {
            public int fetch(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return NativeProduceProbe.fetchError(session.bootstrapEndpoints().addresses().get(broker), "contract-topic", 0);
            }

            public int produce(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return NativeProduceProbe.errorCode(session.bootstrapEndpoints().addresses().get(broker), "contract-topic", 0).orElse(0);
            }

            public int findCoordinator(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return NativePatchProbe.findCoordinatorError(session.bootstrapEndpoints().addresses().get(broker), "contract-group");
            }

            public long lastRecordedSequence(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return traffic().lastRecordedSequence(session);
            }
        });
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.PendingRequestContract.PendingTraffic> pendingTraffic() {
        return Optional.of(new studio.goodlabs.kafka.kestrel.contract.PendingRequestContract.PendingTraffic() {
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

            public void produceOne(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                NativeProduceProbe.produceCodes(session.bootstrapEndpoints().addresses().get(0), "contract-topic", 0);
            }
        });
    }

    public boolean composesErrorAndPatch() {
        return true;
    }

    public Optional<OffsetCommitTraffic> offsetCommitTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.FollowerFetchContract.FollowerView> followerView() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.CompactionContract.CompactionTraffic> compactionTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ReadHoldContract.ReadHoldTraffic> readHoldTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.RetentionTraffic> retentionTraffic() {
        return Optional.of(new RawRetentionTraffic());
    }

    public int retentionRaceRounds() {
        return 200;
    }

    public Optional<HoldTraffic> holdTraffic() {
        return Optional.of(traffic());
    }

    public Optional<ConnectionTraffic> connectionTraffic() {
        return Optional.of(new RawConnectionTraffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ClusterMutationContract.LeaderView> topologyLeaderView() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.CoordinatorRehashContract.CoordinatorView> topologyCoordinatorView() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.GroupLifecycleContract.GroupLifecycleTraffic> groupLifecycleTraffic() {
        return Optional.of(new GroupLifecycleKafkaTraffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.SecurityContract.SecurityClient> securityClient() {
        return Optional.of(new SecurityKafkaClient());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ReadHoldContract.ReadHoldTraffic> triggerTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ControllerContract.ControllerTraffic> controllerTraffic() {
        return Optional.of(new studio.goodlabs.kafka.kestrel.contract.ControllerContract.ControllerTraffic() {
            public int controllerReportedBy(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker) {
                return NativePatchProbe.controllerReportedBy(session.bootstrapEndpoints().addresses().get(broker));
            }

            public int createTopicError(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int broker, String topic) {
                return NativePatchProbe.createTopicError(session.bootstrapEndpoints().addresses().get(broker), topic);
            }
        });
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ScramRotationContract.ScramTraffic> scramTraffic() {
        return Optional.of(new ScramKafkaTraffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.TlsContract.TlsClient> tlsClient() {
        return Optional.of(new TlsKafkaClient());
    }

    public int observationRetention() {
        return RETENTION;
    }

    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ClusterMutationContract.LeaderView> leaderView() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.EndpointsContract.BrokerView> brokerView() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.TopicsContract.TopicView> topicView() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.FrameCorruptionContract.CorruptionTraffic> corruptionTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.PatchTraffic> patchTraffic() {
        return Optional.of(traffic());
    }

    public Optional<CoordinatorRehashContract.CoordinatorView> snapshotCoordinatorView() {
        // A request written by hand, whose answer no client follows or repairs.
        return Optional.of((session, group) ->
                NativePatchProbe.findCoordinatorNode(session.bootstrapEndpoints().addresses().get(0), group));
    }

    public Optional<CoordinatorRehashContract.CoordinatorView> snapshotRepairingClientView() {
        // An unmodified admin client, which follows a stale coordinator, is told it is not one, and asks again.
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.PatchTraffic> snapshotTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.PatchTraffic> advertisedHostTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ApiCeilingContract.ApiVersionsTraffic> advertisedHostLiveness() {
        return Optional.of(new RawApiVersionsTraffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.ApiCeilingContract.ApiVersionsTraffic> apiVersionsTraffic() {
        return Optional.of(new RawApiVersionsTraffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.PartialErrorContract.PartialErrorTraffic> partialErrorTraffic() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.BrokerLifecycleContract.MembershipView> membershipView() {
        return Optional.of(traffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.BrokerLifecycleContract.MembershipView> availabilityMembershipView() {
        return Optional.of(traffic());
    }

    public Optional<ConnectionTraffic> closeConnectionsTraffic() {
        return Optional.of(new RawConnectionTraffic());
    }

    public Optional<studio.goodlabs.kafka.kestrel.contract.BrokerLifecycleContract.MembershipView> closeConnectionsMembershipView() {
        return Optional.of(traffic());
    }

}
