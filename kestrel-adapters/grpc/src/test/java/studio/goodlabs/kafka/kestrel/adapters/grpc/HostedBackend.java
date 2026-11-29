// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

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
        this(backend, "hosted-test-backend", "test", 1, 2);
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
            throw ControlErrors.toStatus(new BackendError.NotFound("no session " + id));
        }
        return session;
    }

    @Override
    public void readState(ControlProto.ReadStateRequest request, StreamObserver<ControlProto.ReadStateResponse> out) {
        respond(out, () -> {
            // Version 2 only: the request says so, because a connection's negotiated version is not known per call.
            if (request.getProtocolVersion() != 2) {
                throw ControlErrors.toStatus(new BackendError.InvalidArgument(
                        "a state read is a protocol version 2 call and the request says version " + request.getProtocolVersion()));
            }
            StateRequest asked = WireMapper.fromWire(request);
            return ControlProto.ReadStateResponse.newBuilder()
                    .setSnapshot(WireMapper.toWire(open(request.getSessionId()).state().snapshot(asked)))
                    .build();
        });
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
                throw new BackendError.InvalidArgument("a session needs an id chosen by the client");
            }
            synchronized (lifecycle) {
                if (abandoned.contains(id)) {
                    throw new BackendError.Closed("session " + id + " was closed before it started");
                }
                Started prior = started.get(id);
                if (prior != null) {
                    if (!prior.spec().equals(request.getSpec())) {
                        throw new BackendError.AlreadyExists("session " + id + " exists with another specification");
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
    public void armConnectionRule(ControlProto.ArmConnectionRuleRequest request, StreamObserver<ControlProto.ArmRuleResponse> out) {
        respond(out, () -> {
            ArmedRule armed = open(request.getSessionId()).faults().armConnection(WireMapper.fromWire(request.getRule()));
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
    public void releaseHold(ControlProto.ReleaseHoldRequest request, StreamObserver<ControlProto.ReleaseHoldResponse> out) {
        respond(out, () -> {
            ControlProto.ReleaseHoldResponse.Builder response = ControlProto.ReleaseHoldResponse.newBuilder();
            for (var outcome : open(request.getSessionId()).faults()
                    .release(new studio.goodlabs.kafka.kestrel.domain.fault.RuleId(request.getRuleId()))) {
                response.addHolds(WireMapper.toWire(outcome));
            }
            return response.build();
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

    /** Credit a client granted on one Observe stream: events the host may still send. */
    static final class Credits {
        private final java.util.concurrent.atomic.AtomicLong available = new java.util.concurrent.atomic.AtomicLong();
        private volatile Runnable onGranted = () -> {};

        void grant(long events) {
            available.accumulateAndGet(events, (have, add) -> have > Long.MAX_VALUE - add ? Long.MAX_VALUE : have + add);
            onGranted.run();
        }

        boolean any() {
            return available.get() > 0;
        }

        void spend() {
            available.updateAndGet(have -> have == Long.MAX_VALUE || have == 0 ? have : have - 1);
        }

        void whenGranted(Runnable callback) {
            onGranted = callback;
        }

        // gRPC lets a cancel handler be set only before the service returns its request observer, so it
        // is installed at once and forwards to whatever relay is serving the stream by then.
        private volatile boolean cancelled;
        private volatile Runnable onCancelled = () -> {};

        void cancel() {
            cancelled = true;
            onCancelled.run();
        }

        void whenCancelled(Runnable callback) {
            onCancelled = callback;
            if (cancelled) {
                callback.run();
            }
        }
    }

    /**
     * The client opens the stream with one start and then grants credit (ADR-0010). The host sends
     * events only against credit, which is what makes a slow subscriber lag across a real transport.
     */
    @Override
    public StreamObserver<ControlProto.ObserveClientMessage> observe(StreamObserver<ControlProto.ObserveResponse> out) {
        Credits credits = new Credits();
        ((ServerCallStreamObserver<ControlProto.ObserveResponse>) out).setOnCancelHandler(credits::cancel);
        return new StreamObserver<>() {
            private boolean started;

            @Override
            public void onNext(ControlProto.ObserveClientMessage message) {
                switch (message.getMessageCase()) {
                    case START:
                        if (started) {
                            out.onError(Status.INVALID_ARGUMENT.withDescription("a second start").asRuntimeException());
                            return;
                        }
                        started = true;
                        observe(message.getStart(), out, credits);
                        return;
                    case CREDIT:
                        if (!started || message.getCredit().getEvents() == 0) {
                            out.onError(Status.INVALID_ARGUMENT.withDescription("credit before the start, or of zero").asRuntimeException());
                            return;
                        }
                        credits.grant(message.getCredit().getEvents());
                        return;
                    default:
                        out.onError(Status.INVALID_ARGUMENT.withDescription("an empty client message").asRuntimeException());
                }
            }

            @Override
            public void onError(Throwable t) {
                // The client cancelled; the cancel handler of the relay ends the backend subscription.
            }

            @Override
            public void onCompleted() {}
        };
    }

    /** Serves one observation once the client has started it. Tests that script a server override this. */
    void observe(ControlProto.ObserveRequest request, StreamObserver<ControlProto.ObserveResponse> out, Credits credits) {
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
        new Relay(stream, next, credits).subscribeTo(publisher);
    }

    /**
     * Passes a backend subscription to a gRPC stream one event at a time, and only against credit,
     * so a slow client makes its own subscription lag (and, past retention, fail) rather than
     * buffering without bound.
     */
    private static final class Relay implements Flow.Subscriber<ScenarioEvent> {

        private final ServerCallStreamObserver<ControlProto.ObserveResponse> stream;
        private final Credits credits;
        private final AtomicInteger work = new AtomicInteger();
        private final AtomicBoolean requested = new AtomicBoolean();
        private volatile Flow.Subscription subscription;
        private volatile boolean done;
        private final Long nextSequence;

        Relay(ServerCallStreamObserver<ControlProto.ObserveResponse> stream, Long nextSequence, Credits credits) {
            this.stream = stream;
            this.nextSequence = nextSequence;
            this.credits = credits;
        }

        void subscribeTo(Flow.Publisher<ScenarioEvent> publisher) {
            credits.whenGranted(this::pump);
            credits.whenCancelled(() -> {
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
                credits.spend();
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
                if (!done && current != null && credits.any() && requested.compareAndSet(false, true)) {
                    current.request(1);
                }
            } while (work.decrementAndGet() != 0);
        }
    }
}
