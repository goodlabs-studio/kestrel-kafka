package studio.goodlabs.kafka.kestrel.adapters.grpc;

import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.ControlErrors;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.WireMapper;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.KestrelControlGrpc;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * A Java host of the control protocol: it serves any {@link ClusterBackend} over gRPC the way the Go
 * sidecar will. It is the reference for what the server side of the protocol must do, and the test
 * server the adapter is checked against (the real backend replaces it in #36).
 */
class HostedBackend extends KestrelControlGrpc.KestrelControlImplBase {

    private final ClusterBackend backend;
    private final String name;
    private final String version;
    private final int minVersion;
    private final int maxVersion;
    private final Map<String, ClusterSession> sessions = new ConcurrentHashMap<>();

    HostedBackend(ClusterBackend backend, String name, String version, int minVersion, int maxVersion) {
        this.backend = backend;
        this.name = name;
        this.version = version;
        this.minVersion = minVersion;
        this.maxVersion = maxVersion;
    }

    HostedBackend(ClusterBackend backend) {
        this(backend, "hosted-test-backend", "test", 1, 1);
    }

    ClusterSession session(ClusterSessionId id) {
        ClusterSession session = sessions.get(id.value());
        if (session == null) {
            throw new IllegalArgumentException("no hosted session " + id);
        }
        return session;
    }

    int openSessions() {
        return sessions.size();
    }

    private static <T> void respond(StreamObserver<T> observer, Supplier<T> call) {
        try {
            T response = call.get();
            observer.onNext(response);
            observer.onCompleted();
        } catch (BackendError e) {
            observer.onError(ControlErrors.toStatus(e));
        } catch (io.grpc.StatusRuntimeException e) {
            observer.onError(e);
        } catch (RuntimeException e) {
            observer.onError(ControlErrors.toStatus(new BackendError.TransportFailure(e.toString(), e)));
        }
    }

    private ClusterSession open(String id) {
        ClusterSession session = sessions.get(id);
        if (session == null) {
            throw Status.NOT_FOUND.withDescription("no session " + id).asRuntimeException();
        }
        return session;
    }

    @Override
    public void negotiate(ControlProto.NegotiateRequest request, StreamObserver<ControlProto.NegotiateResponse> out) {
        respond(out, () -> {
            int low = Math.max(request.getMinProtocolVersion(), minVersion);
            int high = Math.min(request.getMaxProtocolVersion(), maxVersion);
            ControlProto.NegotiateResponse.Builder response = ControlProto.NegotiateResponse.newBuilder()
                    .setMinSupportedVersion(minVersion)
                    .setMaxSupportedVersion(maxVersion)
                    .setBackendName(name)
                    .setBackendVersion(version);
            if (low > high) {
                return response.setCompatible(false)
                        .setReason("no control protocol version is spoken by both sides")
                        .build();
            }
            return response.setCompatible(true).setProtocolVersion(high).build();
        });
    }

    @Override
    public void getCapabilities(
            ControlProto.GetCapabilitiesRequest request, StreamObserver<ControlProto.GetCapabilitiesResponse> out) {
        respond(out, () -> ControlProto.GetCapabilitiesResponse.newBuilder()
                .addAllCapabilityIds(WireMapper.capabilityIds(backend.capabilities().supported()))
                .build());
    }

    @Override
    public void preflight(ControlProto.PreflightRequest request, StreamObserver<ControlProto.PreflightResponse> out) {
        respond(out, () -> {
            PreflightResult result = backend.preflight(
                    WireMapper.fromWire(request.getSpec()), WireMapper.requirements(request.getRequiredCapabilityIdsList()));
            if (result instanceof PreflightResult.Unsupported unsupported) {
                return ControlProto.PreflightResponse.newBuilder()
                        .setSupported(false)
                        .addAllMissingCapabilityIds(WireMapper.capabilityIds(unsupported.missing()))
                        .setReason(unsupported.reason())
                        .build();
            }
            return ControlProto.PreflightResponse.newBuilder().setSupported(true).build();
        });
    }

    @Override
    public void resolveCompatibility(
            ControlProto.ResolveCompatibilityRequest request,
            StreamObserver<ControlProto.ResolveCompatibilityResponse> out) {
        respond(out, () -> {
            Set<CompatibilityRequirement> requirements = new java.util.LinkedHashSet<>();
            request.getBrokerRequirementsList().forEach(r -> requirements.add(WireMapper.fromWire(r)));
            CompatibilityResolution resolution =
                    backend.resolveCompatibility(WireMapper.fromWire(request.getSpec()), requirements);
            if (resolution instanceof CompatibilityResolution.Presents presents) {
                return ControlProto.ResolveCompatibilityResponse.newBuilder()
                        .setPresents(ControlProto.ResolveCompatibilityResponse.Presents.newBuilder()
                                .setPromised(WireMapper.toWire(presents.promised())))
                        .build();
            }
            return ControlProto.ResolveCompatibilityResponse.newBuilder()
                    .setUnsupported(ControlProto.ResolveCompatibilityResponse.Unsupported.newBuilder()
                            .setReason(((CompatibilityResolution.Unsupported) resolution).reason()))
                    .build();
        });
    }

    /** What the host answered for each session it started, so that a repeated start gets the same answer. */
    private record Started(ControlProto.ClusterSpec spec, ControlProto.StartSessionResponse response) {}

    private final Object lifecycle = new Object();
    private final Map<String, Started> started = new java.util.HashMap<>();
    private final Set<String> abandoned = new java.util.HashSet<>();

    /**
     * The session lifecycle of ADR-0010. The client names the session. Starting is idempotent per
     * id; closing is valid in any state and remembers the id, so a start that arrives afterwards
     * (late, duplicated) provisions nothing. One lock orders a start and a close of the same id, so
     * whichever comes first, no session outlives the close.
     */
    @Override
    public void startSession(ControlProto.StartSessionRequest request, StreamObserver<ControlProto.StartSessionResponse> out) {
        respond(out, () -> {
            String id = request.getSessionId();
            if (id.isBlank()) {
                throw Status.INVALID_ARGUMENT.withDescription("a session needs an id chosen by the client").asRuntimeException();
            }
            synchronized (lifecycle) {
                if (abandoned.contains(id)) {
                    throw Status.ABORTED.withDescription("session " + id + " was closed before it started").asRuntimeException();
                }
                Started prior = started.get(id);
                if (prior != null) {
                    if (!prior.spec().equals(request.getSpec())) {
                        throw Status.ALREADY_EXISTS.withDescription("session " + id + " exists with another specification")
                                .asRuntimeException();
                    }
                    return prior.response();
                }
                provisioned++;
                ClusterSession session = backend.start(WireMapper.fromWire(request.getSpec()));
                sessions.put(id, session);
                ControlProto.StartSessionResponse.Builder response = ControlProto.StartSessionResponse.newBuilder()
                        .setSessionId(id)
                        .addAllBootstrapAddresses(session.bootstrapEndpoints().addresses())
                        .addAllRuntimeCapabilityIds(WireMapper.capabilityIds(session.runtimeCapabilities().supported()));
                session.effectiveCompatibility().ifPresent(c -> response.setEffectiveCompatibility(WireMapper.toWire(c)));
                started.put(id, new Started(request.getSpec(), response.build()));
                return response.build();
            }
        });
    }

    @Override
    public void closeSession(ControlProto.CloseSessionRequest request, StreamObserver<ControlProto.CloseSessionResponse> out) {
        respond(out, () -> {
            synchronized (lifecycle) {
                String id = request.getSessionId();
                abandoned.add(id);
                // The session is forgotten only once it has really been released: if close fails,
                // a later CloseSession must find it and retry. The abandoned mark already stops a start.
                ClusterSession session = sessions.get(id);
                if (session != null) {
                    session.close();
                    sessions.remove(id);
                }
                started.remove(id);
            }
            return ControlProto.CloseSessionResponse.getDefaultInstance();
        });
    }

    /** How many times the hosted backend was asked to provision a cluster. */
    int sessionsEverProvisioned() {
        synchronized (lifecycle) {
            return provisioned;
        }
    }

    private int provisioned;

    @Override
    public void armRule(ControlProto.ArmRuleRequest request, StreamObserver<ControlProto.ArmRuleResponse> out) {
        respond(out, () -> {
            ArmedRule armed = open(request.getSessionId()).faults().arm(WireMapper.fromWire(request.getRule()));
            ControlProto.ArmRuleResponse.Builder response = ControlProto.ArmRuleResponse.newBuilder();
            if (armed.replayCursor().isPresent()) {
                response.setReplayCursor(armed.replayCursor().getAsLong());
            }
            return response.build();
        });
    }

    @Override
    public void disarmRule(ControlProto.DisarmRuleRequest request, StreamObserver<ControlProto.DisarmRuleResponse> out) {
        respond(out, () -> {
            open(request.getSessionId()).faults().disarm(new studio.goodlabs.kafka.kestrel.domain.fault.RuleId(request.getRuleId()));
            return ControlProto.DisarmRuleResponse.getDefaultInstance();
        });
    }

    @Override
    public void executeMutation(
            ControlProto.ExecuteMutationRequest request, StreamObserver<ControlProto.ExecuteMutationResponse> out) {
        respond(out, () -> {
            open(request.getSessionId()).mutations().execute(WireMapper.fromWire(request.getMutation()));
            return ControlProto.ExecuteMutationResponse.getDefaultInstance();
        });
    }

    @Override
    public void observe(ControlProto.ObserveRequest request, StreamObserver<ControlProto.ObserveResponse> out) {
        ServerCallStreamObserver<ControlProto.ObserveResponse> stream = (ServerCallStreamObserver<ControlProto.ObserveResponse>) out;
        Flow.Publisher<ScenarioEvent> publisher;
        try {
            ClusterSession session = open(request.getSessionId());
            ReplayPosition position = request.getPositionCase() == ControlProto.ObserveRequest.PositionCase.FROM
                    ? ReplayPosition.from(request.getFrom().getSequence())
                    : ReplayPosition.live();
            publisher = session.observations().events(position);
        } catch (BackendError e) {
            stream.onError(ControlErrors.toStatus(e));
            return;
        } catch (RuntimeException e) {
            stream.onError(e instanceof io.grpc.StatusRuntimeException ? e : ControlErrors.toStatus(new BackendError.TransportFailure(e.toString(), e)));
            return;
        }
        // Only a replay position is known to this host before the first event; a live one is not.
        Long next = request.getPositionCase() == ControlProto.ObserveRequest.PositionCase.FROM
                ? request.getFrom().getSequence()
                : null;
        new Relay(stream, next).subscribeTo(publisher);
    }

    /**
     * Passes a backend subscription to a gRPC stream one event at a time, and only when the stream
     * is ready, so a slow client makes its own subscription lag (and, past retention, fail) rather
     * than buffering without bound.
     */
    private static final class Relay implements Flow.Subscriber<ScenarioEvent> {

        private final ServerCallStreamObserver<ControlProto.ObserveResponse> stream;
        private final AtomicInteger work = new AtomicInteger();
        private final AtomicBoolean requested = new AtomicBoolean();
        private volatile Flow.Subscription subscription;
        private volatile boolean done;
        private final Long nextSequence;

        Relay(ServerCallStreamObserver<ControlProto.ObserveResponse> stream, Long nextSequence) {
            this.stream = stream;
            this.nextSequence = nextSequence;
        }

        void subscribeTo(Flow.Publisher<ScenarioEvent> publisher) {
            stream.setOnReadyHandler(this::pump);
            stream.setOnCancelHandler(() -> {
                done = true;
                Flow.Subscription current = subscription;
                if (current != null) {
                    current.cancel();
                }
            });
            publisher.subscribe(this);
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            ControlProto.ObserveResponse.Subscribed.Builder subscribed = ControlProto.ObserveResponse.Subscribed.newBuilder();
            if (nextSequence != null) {
                subscribed.setNextSequence(nextSequence);
            }
            // Subscribed goes first and alone: only once it is sent may anything pump events.
            stream.onNext(ControlProto.ObserveResponse.newBuilder().setSubscribed(subscribed).build());
            this.subscription = subscription;
            pump();
        }

        @Override
        public void onNext(ScenarioEvent event) {
            requested.set(false);
            if (!done) {
                stream.onNext(ControlProto.ObserveResponse.newBuilder().setEvent(WireMapper.toWire(event)).build());
            }
            pump();
        }

        @Override
        public void onError(Throwable failure) {
            done = true;
            stream.onError(failure instanceof BackendError e
                    ? ControlErrors.toStatus(e)
                    : ControlErrors.toStatus(new BackendError.TransportFailure(failure.toString(), failure)));
        }

        @Override
        public void onComplete() {
            done = true;
            stream.onCompleted();
        }

        private void pump() {
            if (work.getAndIncrement() != 0) {
                return;
            }
            do {
                Flow.Subscription current = subscription;
                if (!done && current != null && stream.isReady() && requested.compareAndSet(false, true)) {
                    current.request(1);
                }
            } while (work.decrementAndGet() != 0);
        }
    }
}
