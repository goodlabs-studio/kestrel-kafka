package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

import java.util.LinkedHashSet;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;

/**
 * A session on a backend reached over the control protocol. Every call carries the session id; the
 * session holds nothing the backend does not (ADR-0003).
 *
 * <p>Whether a port works is decided by the backend: a port the session does not advertise rejects
 * the call with {@link BackendError.CapabilityMissing}, carried back with its capability ids
 * intact. Two exceptions are decided here. {@link #observations()} cannot wait for the
 * backend, because its contract is that a missing capability is rejected when subscribing, not
 * later on the stream; and state inspection is never available, because version 1 of the protocol
 * carries no state queries.
 */
public final class GrpcSession implements ClusterSession {

    private final Rpc rpc;
    private final ClusterSessionId id;
    private final BootstrapEndpoints endpoints;
    private final BackendCapabilities capabilities;
    private final Optional<ClusterCompatibility> effective;
    private final AtomicBoolean closed = new AtomicBoolean();

    private GrpcSession(
            Rpc rpc,
            ClusterSessionId id,
            BootstrapEndpoints endpoints,
            BackendCapabilities capabilities,
            Optional<ClusterCompatibility> effective) {
        this.rpc = rpc;
        this.id = id;
        this.endpoints = endpoints;
        this.capabilities = capabilities;
        this.effective = effective;
    }

    public static GrpcSession open(Rpc rpc, ControlProto.StartSessionResponse response, Set<CapabilityId> notCarried) {
        ClusterSessionId id = WireMapper.checked("session id", () -> new ClusterSessionId(response.getSessionId()));
        BootstrapEndpoints endpoints =
                WireMapper.checked("bootstrap endpoints", () -> new BootstrapEndpoints(response.getBootstrapAddressesList()));
        Set<CapabilityId> runtime = new LinkedHashSet<>(WireMapper.capabilities(response.getRuntimeCapabilityIdsList()));
        runtime.removeAll(notCarried);
        Optional<ClusterCompatibility> effective = response.hasEffectiveCompatibility()
                ? Optional.of(WireMapper.fromWire(response.getEffectiveCompatibility()))
                : Optional.empty();
        return new GrpcSession(rpc, id, endpoints, new BackendCapabilities(runtime), effective);
    }

    @Override
    public ClusterSessionId id() {
        return id;
    }

    @Override
    public BootstrapEndpoints bootstrapEndpoints() {
        return endpoints;
    }

    @Override
    public BackendCapabilities runtimeCapabilities() {
        return capabilities;
    }

    @Override
    public Optional<ClusterCompatibility> effectiveCompatibility() {
        return effective;
    }

    @Override
    public FaultInjectionPort faults() {
        return new FaultInjectionPort() {
            @Override
            public ArmedRule arm(FaultRule rule) {
                ControlProto.ArmRuleResponse response = rpc.unary("arming rule " + rule.id(), stub ->
                        stub.armRule(ControlProto.ArmRuleRequest.newBuilder()
                                .setSessionId(id.value())
                                .setRule(WireMapper.toWire(rule))
                                .build()));
                OptionalLong cursor = response.hasReplayCursor() ? OptionalLong.of(response.getReplayCursor()) : OptionalLong.empty();
                return WireMapper.checked("arm response", () -> new ArmedRule(rule.id(), cursor));
            }

            @Override
            public void disarm(RuleId rule) {
                rpc.unary("disarming rule " + rule, stub ->
                        stub.disarmRule(ControlProto.DisarmRuleRequest.newBuilder()
                                .setSessionId(id.value())
                                .setRuleId(rule.value())
                                .build()));
            }
        };
    }

    @Override
    public ClusterMutationPort mutations() {
        return (ClusterMutation mutation) -> rpc.unary("executing mutation " + mutation.kind(), stub ->
                stub.executeMutation(ControlProto.ExecuteMutationRequest.newBuilder()
                        .setSessionId(id.value())
                        .setMutation(WireMapper.toWire(mutation))
                        .build()));
    }

    @Override
    public ClusterObservationPort observations() {
        return (ReplayPosition position) -> {
            if (!capabilities.supports(CoreCapabilities.OBSERVATION)) {
                throw new BackendError.CapabilityMissing(
                        Set.of(CoreCapabilities.OBSERVATION), "this session does not support observation");
            }
            return subscriber -> new ObservationSubscription(rpc, id, position).start(subscriber);
        };
    }

    @Override
    public StateInspectionPort state() {
        return new StateInspectionPort() {
            @Override
            public StateSnapshot snapshot(StateQuery query) {
                throw new BackendError.CapabilityMissing(
                        Set.of(CoreCapabilities.STATE_INSPECTION),
                        "state inspection is not available through the control protocol (version 1 carries no state queries)");
            }
        };
    }

    /**
     * Releases the cluster. Idempotent: only the first call reaches the backend. The session is
     * marked closed before the call, so a backend that cannot be reached cannot leave it half open;
     * the failure is still reported.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        rpc.unary("closing session " + id, stub ->
                stub.closeSession(ControlProto.CloseSessionRequest.newBuilder().setSessionId(id.value()).build()));
    }
}
