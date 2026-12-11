// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc;

import io.grpc.Channel;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.UUID;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.ControlProtocol;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.GrpcSession;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.Rpc;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.WireMapper;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;

/**
 * A {@link ClusterBackend} that runs out of process and is reached over the KESTREL control
 * protocol (ADR-0010). It owns no process and no channel: the caller supplies a connected
 * {@link Channel} and closes it. Starting and stopping a backend process is a separate concern.
 *
 * <p>{@link #connect} negotiates the control-protocol version before anything else, so an
 * incompatible backend is rejected before a scenario runs, with a message that names both
 * version ranges. Capabilities and Kafka compatibility stay separate from that version.
 *
 * <p>Control protocol version 2 carries state witnesses and version 1 does not, so on a connection that
 * negotiated version 1 this adapter advertises no {@code state.*} capability, whatever the backend says: a capability that cannot
 * be exercised through the adapter must not be advertised through it.
 */
public final class GrpcClusterBackend implements ClusterBackend {

    private final Rpc rpc;
    private final BackendCapabilities capabilities;
    private final int protocolVersion;
    private final String backendName;
    private final String backendVersion;

    private GrpcClusterBackend(
            Rpc rpc, BackendCapabilities capabilities, int protocolVersion, String backendName, String backendVersion) {
        this.rpc = rpc;
        this.capabilities = capabilities;
        this.protocolVersion = protocolVersion;
        this.backendName = backendName;
        this.backendVersion = backendVersion;
    }

    /** The version the backend reported when the control protocol was negotiated; blank is what it did not report, so unknown. */
    @Override
    public java.util.Optional<String> implementationVersion() {
        return backendVersion.isBlank() ? java.util.Optional.empty() : java.util.Optional.of(backendVersion);
    }

    public static GrpcClusterBackend connect(Channel channel) {
        return connect(channel, GrpcBackendOptions.defaults());
    }

    /**
     * Negotiates the protocol version and reads the capabilities of the backend.
     *
     * @throws BackendError.TransportFailure if the backend speaks no common protocol version, does
     *     not speak a negotiable control protocol at all, or cannot be reached
     */
    public static GrpcClusterBackend connect(Channel channel, GrpcBackendOptions options) {
        return connect(channel, options, () -> false);
    }

    // Only the provider of an owned child may supply process-death evidence.
    static GrpcClusterBackend connect(Channel channel, GrpcBackendOptions options, java.util.function.BooleanSupplier ownerDead) {
        Rpc rpc = new Rpc(channel, options, ownerDead);
        ControlProto.NegotiateResponse negotiated = rpc.unary("negotiating the control protocol", stub ->
                stub.negotiate(ControlProto.NegotiateRequest.newBuilder()
                        .setMinProtocolVersion(ControlProtocol.MIN_VERSION)
                        .setMaxProtocolVersion(ControlProtocol.MAX_VERSION)
                        .setClientName(options.clientName())
                        .setClientVersion(options.clientVersion())
                        .build()));
        if (!negotiated.getCompatible()) {
            throw new BackendError.TransportFailure(
                    "incompatible control protocol: this adapter speaks versions " + ControlProtocol.MIN_VERSION + ".."
                            + ControlProtocol.MAX_VERSION + ", backend " + negotiated.getBackendName() + " "
                            + negotiated.getBackendVersion() + " speaks " + negotiated.getMinSupportedVersion() + ".."
                            + negotiated.getMaxSupportedVersion()
                            + (negotiated.getReason().isEmpty() ? "" : ": " + negotiated.getReason()),
                    null);
        }
        int chosen = negotiated.getProtocolVersion();
        if (chosen < ControlProtocol.MIN_VERSION || chosen > ControlProtocol.MAX_VERSION) {
            throw new BackendError.TransportFailure("control protocol violation: the backend chose version " + chosen
                    + ", which this adapter does not speak (" + ControlProtocol.MIN_VERSION + ".."
                    + ControlProtocol.MAX_VERSION + ")", null);
        }
        ControlProto.GetCapabilitiesResponse advertised = rpc.unary("reading the backend capabilities", stub ->
                stub.getCapabilities(ControlProto.GetCapabilitiesRequest.getDefaultInstance()));
        return new GrpcClusterBackend(
                rpc,
                carried(chosen, WireMapper.capabilities(advertised.getCapabilityIdsList())),
                chosen,
                negotiated.getBackendName(),
                negotiated.getBackendVersion());
    }

    /** What a connection that negotiated {@code version} can use: a version 1 connection carries no state capability. */
    private static BackendCapabilities carried(int version, Set<CapabilityId> advertised) {
        Set<CapabilityId> carried = new LinkedHashSet<>(advertised);
        carried.removeIf(id -> !ControlProtocol.carries(version, id));
        return new BackendCapabilities(carried);
    }

    /** The control-protocol version both sides agreed to use. */
    public int protocolVersion() {
        return protocolVersion;
    }

    public String backendName() {
        return backendName;
    }

    public String backendVersion() {
        return backendVersion;
    }

    @Override
    public BackendCapabilities capabilities() {
        return capabilities;
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        ControlProto.PreflightResponse response = rpc.unary("preflight", stub ->
                stub.preflight(ControlProto.PreflightRequest.newBuilder()
                        .setSpec(WireMapper.toWire(spec))
                        .addAllRequiredCapabilityIds(WireMapper.requirementIds(required))
                        .build()));
        Set<CapabilityId> missing = new LinkedHashSet<>();
        for (CapabilityRequirement requirement : required) {
            if (!ControlProtocol.carries(protocolVersion, requirement.id())) {
                missing.add(requirement.id());
            }
        }
        if (response.getSupported() && missing.isEmpty()) {
            return new PreflightResult.Supported();
        }
        String reason = response.getReason();
        if (!response.getSupported()) {
            missing.addAll(WireMapper.capabilities(response.getMissingCapabilityIdsList()));
        } else {
            reason = "the control protocol (version " + protocolVersion + ") cannot carry " + missing;
        }
        return new PreflightResult.Unsupported(missing, reason);
    }

    @Override
    public CompatibilityResolution resolveCompatibility(
            ClusterSpecification spec, Set<CompatibilityRequirement> brokerRequirements) {
        ControlProto.ResolveCompatibilityRequest.Builder request =
                ControlProto.ResolveCompatibilityRequest.newBuilder().setSpec(WireMapper.toWire(spec));
        brokerRequirements.forEach(requirement -> request.addBrokerRequirements(WireMapper.toWire(requirement)));
        ControlProto.ResolveCompatibilityResponse response =
                rpc.unary("resolving Kafka compatibility", stub -> stub.resolveCompatibility(request.build()));
        switch (response.getAnswerCase()) {
            case PRESENTS:
                return new CompatibilityResolution.Presents(WireMapper.fromWire(response.getPresents().getPromised()));
            case UNSUPPORTED:
                return new CompatibilityResolution.Unsupported(response.getUnsupported().getReason());
            default:
                throw new BackendError.TransportFailure(
                        "control protocol violation: the compatibility answer is neither presents nor unsupported", null);
        }
    }

    /**
     * Starts a session under an id this client chooses, so that it owns the session even if the
     * answer never arrives. When the start does not end in a usable session (a timeout, a broken
     * connection, a malformed or contradictory response, a refusal) the id is closed on the backend
     * before the failure is reported: the backend may have provisioned a cluster that no response
     * named, and {@code CloseSession} is valid for an id in any state (ADR-0010). If that close
     * also fails, it is attached to the reported failure as a suppressed exception.
     */
    @Override
    public ClusterSession start(ClusterSpecification spec) {
        String sessionId = UUID.randomUUID().toString();
        try {
            ControlProto.StartSessionResponse response = rpc.unary("starting a session", rpc.options().startTimeout(), stub ->
                    stub.startSession(ControlProto.StartSessionRequest.newBuilder()
                            .setSessionId(sessionId)
                            .setSpec(WireMapper.toWire(spec))
                            .build()));
            return GrpcSession.open(rpc, sessionId, response, protocolVersion);
        } catch (RuntimeException failure) {
            try {
                GrpcSession.close(rpc, sessionId);
            } catch (RuntimeException closing) {
                failure.addSuppressed(closing);
            }
            throw failure;
        }
    }
}
