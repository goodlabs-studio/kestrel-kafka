// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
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
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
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
    private final Object closeLock = new Object();
    private boolean closed; // guarded by closeLock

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

    /**
     * The session the backend started for {@code requestedId}, the id this client chose. A backend
     * that answers with another id has broken the protocol.
     */
    public static GrpcSession open(
            Rpc rpc, String requestedId, ControlProto.StartSessionResponse response, int protocolVersion) {
        if (!requestedId.equals(response.getSessionId())) {
            throw new BackendError.TransportFailure("control protocol violation: session " + requestedId
                    + " was started but the backend answered with session '" + response.getSessionId() + "'", null);
        }
        ClusterSessionId id = WireMapper.checked("session id", () -> new ClusterSessionId(response.getSessionId()));
        BootstrapEndpoints endpoints =
                WireMapper.checked("bootstrap endpoints", () -> new BootstrapEndpoints(response.getBootstrapAddressesList()));
        Set<CapabilityId> runtime = new LinkedHashSet<>(WireMapper.capabilities(response.getRuntimeCapabilityIdsList()));
        runtime.removeIf(capability -> !ControlProtocol.carries(protocolVersion, capability));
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
                ControlProto.ArmRuleResponse response = rpc.mutating("arming rule " + rule.id(), stub ->
                        stub.armRule(ControlProto.ArmRuleRequest.newBuilder()
                                .setSessionId(id.value())
                                .setRule(WireMapper.toWire(rule))
                                .build()));
                OptionalLong cursor = response.hasReplayCursor() ? OptionalLong.of(response.getReplayCursor()) : OptionalLong.empty();
                return WireMapper.checked("arm response", () -> new ArmedRule(rule.id(), cursor));
            }

            @Override
            public ArmedRule armConnection(studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule) {
                // A session that does not advertise it refuses before anything is sent (the backend may predate the call).
                Set<CapabilityId> missing = new LinkedHashSet<>(rule.required());
                missing.removeAll(capabilities.supported());
                if (!missing.isEmpty()) {
                    throw new BackendError.CapabilityMissing(missing, "this session does not advertise " + missing);
                }
                ControlProto.ArmRuleResponse response = rpc.mutating("arming connection rule " + rule.id(), stub ->
                        stub.armConnectionRule(ControlProto.ArmConnectionRuleRequest.newBuilder()
                                .setSessionId(id.value())
                                .setRule(WireMapper.toWire(rule))
                                .build()));
                OptionalLong cursor = response.hasReplayCursor() ? OptionalLong.of(response.getReplayCursor()) : OptionalLong.empty();
                return WireMapper.checked("arm response", () -> new ArmedRule(rule.id(), cursor));
            }

            @Override
            public void disarm(RuleId rule) {
                rpc.mutating("disarming rule " + rule, stub ->
                        stub.disarmRule(ControlProto.DisarmRuleRequest.newBuilder()
                                .setSessionId(id.value())
                                .setRuleId(rule.value())
                                .build()));
            }

            @Override
            public List<HoldOutcome> release(RuleId rule) {
                // A session that advertises no hold has nothing to release, and a backend that predates the call
                // could not answer it: refuse here instead of sending it.
                if (capabilities.supported().stream().noneMatch(c -> c.value().contains(".hold.") || c.value().contains(".withhold."))) {
                    throw new BackendError.CapabilityMissing(
                            Set.of(), "this session advertises no hold, so rule " + rule + " holds nothing to release");
                }
                ControlProto.ReleaseHoldResponse response = rpc.mutating("releasing the hold of rule " + rule, stub ->
                        stub.releaseHold(ControlProto.ReleaseHoldRequest.newBuilder()
                                .setSessionId(id.value())
                                .setRuleId(rule.value())
                                .build()));
                List<HoldOutcome> outcomes = new ArrayList<>();
                for (ControlProto.HoldResolution resolution : response.getHoldsList()) {
                    outcomes.add(WireMapper.fromWire(resolution));
                }
                if (outcomes.isEmpty()) {
                    // The backend answered a release and named nothing: not a resolution.
                    throw new BackendError.TransportFailure(
                            "the backend released the hold of rule " + rule + " and reported no outcome", null);
                }
                return List.copyOf(outcomes);
            }
        };
    }

    @Override
    public ClusterMutationPort mutations() {
        return new ClusterMutationPort() {
            @Override
            public void execute(ClusterMutation mutation) {
                rpc.mutating("executing mutation " + mutation.kind(), stub ->
                        stub.executeMutation(ControlProto.ExecuteMutationRequest.newBuilder()
                                .setSessionId(id.value())
                                .setMutation(WireMapper.toWire(mutation))
                                .build()));
            }

            @Override
            public studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult executeWithResult(ClusterMutation mutation) {
                // Refused here, before anything is sent, so a session that cannot report an effect changes nothing.
                CapabilityId needed = new CapabilityId("cluster.mutation.result." + mutation.kind());
                if (!capabilities.supports(needed)) {
                    throw new BackendError.CapabilityMissing(Set.of(needed),
                            "this session does not report the established effect of a " + mutation.kind() + " mutation");
                }
                String operation = "executing mutation " + mutation.kind() + " with its result";
                ControlProto.ExecuteMutationResponse response = rpc.mutating(operation, stub ->
                        stub.executeMutation(ControlProto.ExecuteMutationRequest.newBuilder()
                                .setSessionId(id.value())
                                .setMutation(WireMapper.toWire(mutation))
                                .setWantResult(true)
                                .build()));
                // The call was acknowledged, so the mutation may have taken effect: an answer that is missing, of the wrong
                // kind or incomplete is an unknown effect, never a success and never a guessed identity.
                boolean adds = mutation.kind().equals("add-broker");
                String malformed = null;
                try {
                    switch (response.getEffectCase()) {
                        case BROKER_ADDED:
                            if (adds && response.getBrokerAdded().hasBrokerId()) {
                                return new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult.BrokerAdded(
                                        new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(response.getBrokerAdded().getBrokerId()));
                            }
                            break;
                        case APPLIED:
                            if (!adds) {
                                return new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult.Applied(mutation.kind());
                            }
                            break;
                        default:
                            break;
                    }
                } catch (IllegalArgumentException invalid) {
                    // An identity the domain rejects (a negative broker id) is a malformed effect, not an escaping defect.
                    malformed = " with an invalid effect (" + invalid.getMessage() + ")";
                }
                throw new BackendError.Unresolved(operation, BackendError.Unresolved.Cause.BACKEND_REPORTED,
                        "the backend acknowledged the mutation but returned " + response.getEffectCase()
                                + (malformed == null ? " instead of its effect" : malformed), null);
            }
        };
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
            public StateSnapshot snapshot(StateRequest request) {
                synchronized (closeLock) {
                    if (closed) {
                        throw new BackendError.Closed("session " + id + " is closed: state is read only while it is open");
                    }
                }
                // A session refuses what it does not advertise before anything is sent: the connection may be
                // version 1, which has no such call, and a backend never answers a weaker witness than asked.
                Set<CapabilityId> missing = new LinkedHashSet<>();
                for (CapabilityId needed : request.requiredCapabilities()) {
                    if (!capabilities.supports(needed)) {
                        missing.add(needed);
                    }
                }
                if (!missing.isEmpty()) {
                    throw new BackendError.CapabilityMissing(
                            missing, "this session does not advertise " + missing + ", needed for a " + request.query().kind() + " witness");
                }
                ControlProto.ReadStateResponse response = rpc.unary("reading a " + request.query().kind() + " witness", stub ->
                        stub.readState(ControlProto.ReadStateRequest.newBuilder()
                                .setSessionId(id.value())
                                .setQuery(WireMapper.toWire(request.query()))
                                .setMinimum(WireMapper.toWire(request.minimum()))
                                .setProtocolVersion(ControlProtocol.STATE_VERSION)
                                .build()));
                if (!response.hasSnapshot()) {
                    throw WireMapper.violation("a state read was answered with no snapshot");
                }
                return WireMapper.fromWire(response.getSnapshot());
            }
        };
    }

    /**
     * Releases the cluster. Idempotent: once the backend has confirmed, further calls do nothing.
     * A close that fails (the backend cannot be reached, the deadline passes) is reported and the
     * session stays open, so closing again retries it: {@code CloseSession} is idempotent on the
     * backend, and a session whose release was never confirmed must not be forgotten.
     */
    @Override
    public void close() {
        synchronized (closeLock) {
            if (closed) {
                return;
            }
            close(rpc, id.value());
            closed = true;
        }
    }

    /** {@code CloseSession} for an id in any state, including one whose start was never confirmed. */
    public static void close(Rpc rpc, String sessionId) {
        if (rpc.confirmedOwnerDeath()) return;
        try {
            rpc.unary("closing session " + sessionId, stub ->
                    stub.closeSession(ControlProto.CloseSessionRequest.newBuilder().setSessionId(sessionId).build()));
        } catch (BackendError failure) {
            if (!rpc.confirmedOwnerDeath()) throw failure;
        }
    }
}
