// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc;

import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;
import studio.goodlabs.kafka.kestrel.contract.ConnectionClosedEventContract;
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
import studio.goodlabs.kafka.kestrel.contract.StateTraffic;
import studio.goodlabs.kafka.kestrel.contract.StateWitnessContract;
import studio.goodlabs.kafka.kestrel.contract.ResponseErrorsContract;
import studio.goodlabs.kafka.kestrel.contract.CoreBackendContract;
import studio.goodlabs.kafka.kestrel.contract.FaultAppliedEventContract;
import studio.goodlabs.kafka.kestrel.contract.FaultArmingContract;
import studio.goodlabs.kafka.kestrel.contract.HoldContract;
import studio.goodlabs.kafka.kestrel.contract.HoldTraffic;
import studio.goodlabs.kafka.kestrel.contract.HonestyContract;
import studio.goodlabs.kafka.kestrel.contract.ObservationContract;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic;
import studio.goodlabs.kafka.kestrel.contract.OffsetCommitFaultContract;
import studio.goodlabs.kafka.kestrel.contract.OffsetCommitTraffic;
import studio.goodlabs.kafka.kestrel.contract.ObservingBackend;
import studio.goodlabs.kafka.kestrel.contract.RequestObservedEventContract;
import studio.goodlabs.kafka.kestrel.contract.ResponseWrittenEventContract;
import studio.goodlabs.kafka.kestrel.contract.RuleArmedEventContract;
import studio.goodlabs.kafka.kestrel.contract.RuleArmingContract;
import studio.goodlabs.kafka.kestrel.contract.RuleMatchedEventContract;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;

/**
 * The backend contract suite, run against the gRPC adapter talking to a hosted double: every
 * guarantee of the ports (arming, observation with strict replay, typed failures, honesty about
 * what is advertised) must survive the trip over the control protocol.
 */
class GrpcAdapterContractTest implements CoreBackendContract, HonestyContract, FaultArmingContract, RuleArmingContract,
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
        StateWitnessContract,
        OffsetCommitFaultContract,
        HoldContract,
        studio.goodlabs.kafka.kestrel.contract.ConnectionFaultContract,
        studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract {

    private static final int RETENTION = 64;

    /**
     * The double behind the adapter keeps time the test controls: a stall, hold or retention bound passes when a client waits on it,
     * not after a real wait. What this class verifies is the wire and the host's mapping, and neither depends on elapsed real time;
     * the real transport and real bounds are verified by the kfake backend test through the same adapter.
     */
    private final ObservingBackend double_ = new ObservingBackend(
                    ObservingBackend.ALL_CAPABILITIES,
                    RETENTION,
                    ObservingBackend.Flaw.NONE)
            .withVirtualTime(new studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource());

    @Override
    public Optional<HoldTraffic> holdTraffic() {
        return Optional.of(new HostedHoldTraffic(fixture.host, double_.holdTraffic()));
    }

    @Override
    public Optional<studio.goodlabs.kafka.kestrel.contract.ConnectionTraffic> connectionTraffic() {
        studio.goodlabs.kafka.kestrel.contract.ConnectionTraffic direct = double_.connectionTraffic();
        return Optional.of(new studio.goodlabs.kafka.kestrel.contract.ConnectionTraffic() {
            @Override
            public Connection connect(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session) {
                return direct.connect(fixture.host.session(session.id()));
            }

            // The clock of the hosted double is the clock of its traffic: bounds are measured and waited on there.
            @Override
            public long nanoTime() {
                return direct.nanoTime();
            }

            @Override
            public java.time.Instant now() {
                return direct.now();
            }

            @Override
            public void elapse(java.time.Duration duration) {
                direct.elapse(duration);
            }

            @Override
            public void letPass(java.time.Duration duration) {
                direct.letPass(duration);
            }
        });
    }

    @Override
    public Optional<TransactionVisibilityTraffic> transactionVisibilityTraffic() {
        TransactionVisibilityTraffic direct = double_.transactionVisibilityTraffic();
        return Optional.of(new TransactionVisibilityTraffic() {
            @Override
            public OpenTransaction begin(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int records) {
                return direct.begin(fixture.host.session(session.id()), records);
            }

            @Override
            public void produce(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, int records) {
                direct.produce(fixture.host.session(session.id()), records);
            }

            @Override
            public IsolationView view(studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session, boolean readCommitted) {
                return direct.view(fixture.host.session(session.id()), readCommitted);
            }
        });
    }

    @Override
    public Optional<OffsetCommitTraffic> offsetCommitTraffic() {
        return Optional.of(new HostedOffsetCommitTraffic(fixture.host, double_.offsetCommitTraffic()));
    }

    @Override
    public Optional<StateTraffic> stateTraffic() {
        return Optional.of(new HostedStateTraffic(fixture.host, double_.stateTraffic()));
    }
    private final HostedFixture fixture = new HostedFixture(double_);

    @AfterEach
    void tearDown() {
        fixture.close();
        double_.assertNoOutstandingVirtualWork(); // nothing the double scheduled outlives the test
    }

    @Override
    public ClusterBackend createBackend() {
        return fixture.connect();
    }

    @Override
    public int observationRetention() {
        return RETENTION;
    }

    @Override
    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(new HostedTraffic(fixture.host, double_.traffic()));
    }
}

/** The same, with the hosted double delivering from another thread after a delay. */
class AsynchronousGrpcAdapterContractTest implements CoreBackendContract, HonestyContract, FaultArmingContract,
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
        ConnectionIdentityContract {

    private static final int RETENTION = 16;

    private final ObservingBackend double_ =
            new ObservingBackend(ObservingBackend.ALL_OBSERVATION, RETENTION, ObservingBackend.Flaw.NONE, true);
    private final HostedFixture fixture = new HostedFixture(double_);

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    @Override
    public ClusterBackend createBackend() {
        return fixture.connect();
    }

    @Override
    public int observationRetention() {
        return RETENTION;
    }

    @Override
    public Optional<ObservationTraffic> observationTraffic() {
        return Optional.of(new HostedTraffic(fixture.host, double_.traffic()));
    }
}

/** A backend that advertises nothing runs only the mandatory contracts, through the adapter too. */
class GrpcAdapterOverTheStubContractTest implements CoreBackendContract, HonestyContract {

    private final HostedFixture fixture = new HostedFixture(new InMemoryBackend());

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    @Override
    public ClusterBackend createBackend() {
        return fixture.connect();
    }
}

/**
 * Traffic is generated on the hosted double directly, as it would be on the real backend: the
 * system under test talks to the simulated Kafka brokers, never through the control protocol.
 */
final class HostedTraffic implements ObservationTraffic {

    private final HostedBackend host;
    private final ObservationTraffic direct;

    HostedTraffic(HostedBackend host, ObservationTraffic direct) {
        this.host = host;
        this.direct = direct;
    }

    private ClusterSession hosted(ClusterSession adapterSession) {
        return host.session(adapterSession.id());
    }

    @Override
    public long lastRecordedSequence(ClusterSession session) {
        return direct.lastRecordedSequence(hosted(session));
    }

    @Override
    public void sendRequest(ClusterSession session) {
        direct.sendRequest(hosted(session));
    }

    @Override
    public void sendMatchingRequest(ClusterSession session, FaultRule rule) {
        direct.sendMatchingRequest(hosted(session), rule);
    }

    @Override
    public void sendIdempotentProduces(ClusterSession session, int count) {
        direct.sendIdempotentProduces(hosted(session), count);
    }

    @Override
    public void fetchBeyondTheEndOfTheLog(ClusterSession session) {
        direct.fetchBeyondTheEndOfTheLog(hosted(session));
    }

    @Override
    public studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors askByHand(
            ClusterSession session, HandRequest request) {
        return direct.askByHand(hosted(session), request);
    }

    @Override
    public void sendFetches(ClusterSession session, int count) {
        direct.sendFetches(hosted(session), count);
    }

    @Override
    public void sendProducesFromClient(ClusterSession session, int produces) {
        direct.sendProducesFromClient(hosted(session), produces);
    }

    @Override
    public void sendRequestWithPayload(ClusterSession session, int payloadBytes) {
        direct.sendRequestWithPayload(hosted(session), payloadBytes);
    }

    @Override
    public void sendProduceWithAcks(ClusterSession session, short acks) {
        direct.sendProduceWithAcks(hosted(session), acks);
    }

    @Override
    public void runConsumerProtocolMember(ClusterSession session, String group) {
        direct.runConsumerProtocolMember(hosted(session), group);
    }

    @Override
    public void runStaticGroupMember(ClusterSession session, String group, String instanceId) {
        direct.runStaticGroupMember(hosted(session), group, instanceId);
    }

    @Override
    public void closeConnection(ClusterSession session) {
        direct.closeConnection(hosted(session));
    }

    @Override
    public void sendByHand(ClusterSession session, DetailRequest request) {
        direct.sendByHand(hosted(session), request);
    }
}

/** OffsetCommit traffic on the hosted double directly: ordinary clients never go through the control protocol. */
final class HostedOffsetCommitTraffic implements OffsetCommitTraffic {

    private final HostedBackend host;
    private final OffsetCommitTraffic direct;

    HostedOffsetCommitTraffic(HostedBackend host, OffsetCommitTraffic direct) {
        this.host = host;
        this.direct = direct;
    }

    @Override
    public long lastRecordedSequence(ClusterSession session) {
        return direct.lastRecordedSequence(host.session(session.id()));
    }

    @Override
    public CommitResult commit(ClusterSession session, String group, long offset) {
        return direct.commit(host.session(session.id()), group, offset);
    }
}

/** Hold traffic on the hosted double directly: ordinary clients never go through the control protocol. */
final class HostedHoldTraffic implements HoldTraffic {

    private final HostedBackend host;
    private final HoldTraffic direct;

    HostedHoldTraffic(HostedBackend host, HoldTraffic direct) {
        this.host = host;
        this.direct = direct;
    }

    @Override
    public long lastRecordedSequence(ClusterSession session) {
        return direct.lastRecordedSequence(host.session(session.id()));
    }

    @Override
    public PendingRequest start(ClusterSession session, Api api) {
        return direct.start(host.session(session.id()), api);
    }

    @Override
    public long nanoTime() {
        return direct.nanoTime();
    }

    @Override
    public java.time.Instant now() {
        return direct.now();
    }

    @Override
    public void elapse(java.time.Duration duration) {
        direct.elapse(duration);
    }

    @Override
    public void letPass(java.time.Duration duration) {
        direct.letPass(duration);
    }
}

/** State traffic on the hosted double directly: ordinary clients never go through the control protocol. */
final class HostedStateTraffic implements StateTraffic {

    private final HostedBackend host;
    private final StateTraffic direct;

    HostedStateTraffic(HostedBackend host, StateTraffic direct) {
        this.host = host;
        this.direct = direct;
    }

    @Override
    public long lastRecordedSequence(ClusterSession session) {
        return direct.lastRecordedSequence(host.session(session.id()));
    }

    @Override
    public void produceKeyed(ClusterSession session, java.util.List<String> keys) {
        direct.produceKeyed(host.session(session.id()), keys);
    }

    @Override
    public void consumeAndCommit(ClusterSession session, String group, int records) {
        direct.consumeAndCommit(host.session(session.id()), group, records);
    }
}
