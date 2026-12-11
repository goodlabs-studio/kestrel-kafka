// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import io.grpc.BindableService;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Flow;
import java.util.function.Supplier;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.host.wire.EventsGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.ClusterGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.FaultsGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.HostGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.OperationsGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.host.wire.ScenariosGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.CatalogueGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.SessionsGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.StateGrpc;

/** The gRPC glue of the host: it authenticates, delegates to {@link HostCore}, and translates failures. No semantics live here. */
public final class RemoteServices {

    private static final Context.Key<byte[]> SECRET = Context.key("kestrel-bearer-secret");
    private static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    private RemoteServices() {}

    /** Reads the standard {@code authorization} metadata: {@code Bearer <secret>}. A missing or malformed value is no credential. */
    public static ServerInterceptor authentication() {
        return new ServerInterceptor() {
            @Override
            public <Q, R> ServerCall.Listener<Q> interceptCall(
                    ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
                String value = headers.get(AUTHORIZATION);
                byte[] secret = null;
                if (value != null && value.regionMatches(true, 0, "Bearer ", 0, 7) && value.length() > 7) {
                    secret = value.substring(7).getBytes(StandardCharsets.UTF_8);
                }
                return Contexts.interceptCall(Context.current().withValue(SECRET, secret), call, headers, next);
            }
        };
    }

    public static List<BindableService> services(HostCore core) {
        List<BindableService> services = new ArrayList<>(
                List.of(new HostService(core), new SessionsService(core), new OperationsService(core), new EventsService(core)));
        if (core.faults()) {
            services.add(new FaultsService(core));
            services.add(new ClusterService(core));
        }
        if (core.witnesses()) {
            services.add(new StateService(core));
        }
        if (core.scenarios()) {
            services.add(new ScenariosService(core));
            services.add(new CatalogueService(core));
        }
        return services;
    }

    private static byte[] secret() {
        return SECRET.get();
    }

    private static <T> void unary(StreamObserver<T> out, Supplier<T> work) {
        try {
            T response = work.get();
            out.onNext(response);
            out.onCompleted();
        } catch (StatusRuntimeException refused) {
            out.onError(refused);
        } catch (BackendError e) {
            out.onError(RemoteErrors.refusal(RemoteErrors.detail(e)));
        } catch (RuntimeException e) {
            out.onError(RemoteErrors.refusal(
                    RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE, "the host failed unexpectedly: " + e.getClass().getSimpleName()));
        }
    }

    /**
     * Runs {@code work} outside the current call's context. A gRPC client call made under a server call's context is
     * cancelled when that server call ends, so anything that must outlive the call (the subscription of a fault handle)
     * is created detached.
     */
    private static <T> T detached(Supplier<T> work) {
        Context previous = Context.ROOT.attach();
        try {
            return work.get();
        } finally {
            Context.ROOT.detach(previous);
        }
    }

    /**
     * Runs a blocking wait so that the client's cancellation (or its deadline) releases it. A blocking unary handler holds
     * the call's own executor, so the cancel callback of the call cannot run until it returns; the call's {@link Context} is
     * cancelled promptly on another thread, and its listener interrupts the waiting thread, which ends the wait. The
     * interrupt is guarded, so it can never reach the thread after the wait returned and the thread went back to the pool.
     */
    private static <T> T cancellable(Supplier<T> wait) {
        Thread waiter = Thread.currentThread();
        Object guard = new Object();
        boolean[] waiting = {true};
        Context.CancellationListener listener = cancelled -> {
            synchronized (guard) {
                if (waiting[0]) {
                    waiter.interrupt();
                }
            }
        };
        Context.current().addListener(listener, Runnable::run);
        try {
            return wait.get();
        } finally {
            synchronized (guard) {
                waiting[0] = false;
            }
            Context.current().removeListener(listener);
            Thread.interrupted();
        }
    }

    /** A credential is needed before anything else is revealed, including whether a feature is supported. */
    private static void requireCredential() {
        if (secret() == null) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_UNAUTHENTICATED, "no credential was presented");
        }
    }

    private static final class HostService extends HostGrpc.HostImplBase {
        private final HostCore core;

        HostService(HostCore core) {
            this.core = core;
        }

        @Override
        public void getCapabilities(
                RemoteProto.GetCapabilitiesRequest request, StreamObserver<RemoteProto.GetCapabilitiesResponse> out) {
            unary(out, () -> {
                core.authenticatePrincipal(secret());
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                RemoteProto.GetCapabilitiesResponse.Builder response = RemoteProto.GetCapabilitiesResponse.newBuilder()
                        .setHostInstanceId(core.instanceId())
                        .setProtocolMinor(HostCore.PROTOCOL_MINOR)
                        .setLimits(RemoteProto.Limits.newBuilder()
                                .setMaxOperationRecordsPerSession(core.limits().maxOperationRecordsPerSession())
                                .setMaxSessionsCreatedPerPrincipal(core.limits().maxSessionsCreatedPerPrincipal())
                                .setMaxSubscriptionsPerSession(core.limits().maxSubscriptionsPerSession())
                                .setMaxAwaitMillis(core.limits().maxAwaitMillis())
                                .setMaxFinishEvents(core.limits().maxFinishEvents())
                                .setMaxFinishBytes(core.limits().maxFinishBytes())
                                .setMaxWitnessBytes(core.limits().maxWitnessBytes()))
                        .addAllBackends(core.backends())
                        .addAllSupportedFeatures(core.features());
                if (core.scenarios()) {
                    response.getLimitsBuilder()
                            .setMaxRunsPerPrincipal(core.runLimits().maxRunsPerPrincipal())
                            .setMaxConcurrentRuns(core.runLimits().maxConcurrentRuns())
                            .setMaxDefinitionBytes(core.runLimits().maxDefinitionBytes())
                            .setMaxRunEvents(core.runLimits().maxRunEvents())
                            .setMaxStreamsPerRun(core.runLimits().maxStreamsPerRun())
                            .setMaxRunEvidenceBytes(RunEvidenceArchive.MAX_BYTES)
                            .setMaxRetainedRunEvidenceBytes(RunEvidenceArchive.HOST_BYTES)
                            .setMaxRunEvidenceItems(RunEvidenceArchive.MAX_ITEMS)
                            .setMaxRunEvidencePageBytes(RunEvidenceArchive.PAGE_BYTES);
                }
                return response.build();
            });
        }
    }

    private static final class SessionsService extends SessionsGrpc.SessionsImplBase {
        private final HostCore core;

        SessionsService(HostCore core) {
            this.core = core;
        }

        @Override
        public void createSession(RemoteProto.CreateSessionRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.authenticatePrincipal(secret());
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.create(core.validate(request));
            });
        }

        @Override
        public void closeSession(RemoteProto.CloseSessionRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.lifecycle(core.authorised(request.getSessionId(), secret()), request.getIdempotencyKey(), false);
            });
        }

        @Override
        public void finishSession(RemoteProto.FinishSessionRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.lifecycle(core.authorised(request.getSessionId(), secret()), request.getIdempotencyKey(), true);
            });
        }
    }

    private static final class OperationsService extends OperationsGrpc.OperationsImplBase {
        private final HostCore core;

        OperationsService(HostCore core) {
            this.core = core;
        }

        @Override
        public void get(RemoteProto.GetOperationRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                switch (request.getScopeCase()) {
                    case CREATION_SCOPE:
                        core.authenticatePrincipal(secret());
                        return core.operationOfCreation(request.getIdempotencyKey());
                    case RUN_CREATION_SCOPE:
                        // A separate namespace from the session creation keys: the principal's credential authorises it, and
                        // an unknown key and a key of the other namespace get the same refusal.
                        core.authenticatePrincipal(secret());
                        return core.operationOfRunCreation(request.getIdempotencyKey());
                    case SESSION_ID:
                        return core.operationOfSessionOrRecovery(request.getSessionId(), secret(), request.getIdempotencyKey());
                    default:
                        throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "name a session or a creation scope");
                }
            });
        }
    }

    /** B4b: a read of one witness. Same admission as the other session calls, no key and no record. */
    private static final class StateService extends StateGrpc.StateImplBase {
        private final HostCore core;

        StateService(HostCore core) {
            this.core = core;
        }

        @Override
        public void readState(RemoteProto.ReadStateRequest request, StreamObserver<RemoteProto.StateWitness> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.readState(core.authorised(request.getSessionId(), secret()), request);
            });
        }
    }

    /**
     * D9: scenario runs. The principal's credential authorises every call (a run is the principal's, there is no
     * session behind it), after the same credential, instance and feature checks as the other services. A refusal of
     * ValidateScenario and CreateRun happens before anything exists.
     */
    private static final class CatalogueService extends CatalogueGrpc.CatalogueImplBase {
        private final HostCore core;
        CatalogueService(HostCore core) { this.core = core; }
        private void admit(String instance, List<String> features) {
            requireCredential();
            core.authenticatePrincipal(secret());
            core.checkInstance(instance);
            core.checkFeatures(features);
        }
        @Override public void listScenarios(RemoteProto.ListScenariosRequest request,
                StreamObserver<RemoteProto.ListScenariosResponse> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                return RemoteProto.ListScenariosResponse.newBuilder().addAllScenarios(RemoteCatalogue.list(core, request.getRequiredFeaturesList())).build();
            });
        }
        @Override public void describeScenario(RemoteProto.DescribeScenarioRequest request,
                StreamObserver<RemoteProto.CatalogueScenario> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                return RemoteCatalogue.describe(core, request.getId(), request.getRevision(), request.getRequiredFeaturesList());
            });
        }
        @Override public void listScenarioDescriptors(RemoteProto.ListScenarioDescriptorsRequest request,
                StreamObserver<RemoteProto.ListScenarioDescriptorsResponse> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), withFeature(request.getRequiredFeaturesList(), HostCore.FEATURE_CATALOGUE_DESCRIPTORS));
                return RemoteCatalogue.listDescriptors();
            });
        }
        @Override public void describeScenarioDescriptor(RemoteProto.DescribeScenarioRequest request,
                StreamObserver<RemoteProto.CatalogueDescriptor> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), withFeature(request.getRequiredFeaturesList(), HostCore.FEATURE_CATALOGUE_DESCRIPTORS));
                return RemoteCatalogue.describeDescriptor(request.getId(), request.getRevision());
            });
        }
        /** A new operation is always its own feature: an old or differently configured host refuses it explicitly. */
        private static List<String> withFeature(List<String> required, String feature) {
            var all = new java.util.ArrayList<>(required);
            if (!all.contains(feature)) all.add(feature);
            return all;
        }
        @Override public void instantiateScenario(RemoteProto.InstantiateScenarioRequest request,
                StreamObserver<RemoteProto.CatalogueScenario> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                return RemoteCatalogue.instantiate(core, request.getId(), request.getRevision(), request.getArgumentsMap(), request.getRequiredFeaturesList());
            });
        }

    }

    private static final class ScenariosService extends ScenariosGrpc.ScenariosImplBase {
        private final HostCore core;

        ScenariosService(HostCore core) {
            this.core = core;
        }

        private void admit(String instance, List<String> features) {
            requireCredential();
            core.authenticatePrincipal(secret());
            core.checkInstance(instance);
            core.checkFeatures(features);
        }

        @Override
        public void composeScenario(RemoteProto.ComposeScenarioRequest request, StreamObserver<RemoteProto.ComposeScenarioResponse> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), withFeature(request.getRequiredFeaturesList(), HostCore.FEATURE_COMPOSE));
                return core.composeScenario(request);
            });
        }

        @Override
        public void listManagedExecutors(RemoteProto.ListManagedExecutorsRequest request,
                StreamObserver<RemoteProto.ListManagedExecutorsResponse> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), withFeature(request.getRequiredFeaturesList(), HostCore.FEATURE_MANAGED));
                return core.listManagedExecutors();
            });
        }

        @Override
        public void preflightRun(RemoteProto.PreflightRunRequest request, StreamObserver<RemoteProto.PreflightRunResponse> out) {
            unary(out, () -> {
                // The managed lane is its own feature, added for the caller; the preflight itself must be asked for by name.
                var features = request.hasManagedExecutor() ? withFeature(request.getRequiredFeaturesList(), HostCore.FEATURE_MANAGED)
                        : request.hasRemoteBinding() ? withFeature(request.getRequiredFeaturesList(), HostCore.FEATURE_BINDING_SESSION)
                        : request.getRequiredFeaturesList();
                admit(request.getHostInstanceId(), features);
                return core.preflightRun(request);
            });
        }

        @Override
        public void createManagedRun(RemoteProto.CreateManagedRunRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), withFeature(request.getRequiredFeaturesList(), HostCore.FEATURE_MANAGED));
                return core.createManagedRun(request);
            });
        }

        @Override
        public void createBoundRun(RemoteProto.CreateBoundRunRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), withFeature(request.getRequiredFeaturesList(), HostCore.FEATURE_BINDING_SESSION));
                return core.createBoundRun(request);
            });
        }

        /**
         * The consumer's stream of a bound run. The credential is read here, on the call, and the first message (Attach) is checked by the host before
         * the run's session sees anything; a call refused before then ends with its typed status and no session exists.
         */
        @Override
        public StreamObserver<RemoteProto.BindingClientMessage> openBindingSession(StreamObserver<RemoteProto.BindingHostMessage> out) {
            try {
                requireCredential();
                return core.openBindingSession(secret(), out);
            } catch (StatusRuntimeException refused) {
                out.onError(refused);
            } catch (RuntimeException e) {
                out.onError(RemoteErrors.refusal(
                        RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE, "the host failed unexpectedly: " + e.getClass().getSimpleName()));
            }
            return new StreamObserver<>() {
                @Override public void onNext(RemoteProto.BindingClientMessage ignored) { /* the call was refused */ }
                @Override public void onError(Throwable ignored) { /* the call was refused */ }
                @Override public void onCompleted() { /* the call was refused */ }
            };
        }

        /** A new operation is its own feature: an old or unconfigured host refuses it explicitly, never falls back. */
        private static List<String> withFeature(List<String> required, String feature) {
            var all = new java.util.ArrayList<>(required);
            if (!all.contains(feature)) all.add(feature);
            return all;
        }

        @Override
        public void validateScenario(RemoteProto.ValidateScenarioRequest request, StreamObserver<RemoteProto.ValidateScenarioResponse> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                return core.validateScenario(request);
            });
        }

        @Override
        public void createRun(RemoteProto.CreateRunRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                return core.createRun(request);
            });
        }

        @Override
        public void getRun(RemoteProto.GetRunRequest request, StreamObserver<RemoteProto.Run> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                return core.getRun(request.getRunId());
            });
        }

        @Override
        public void readRunEvidence(RemoteProto.ReadRunEvidenceRequest request, StreamObserver<RemoteProto.RunEvidencePage> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                return core.readRunEvidence(request);
            });
        }

        @Override
        public void exportRunReport(RemoteProto.ExportRunReportRequest request, StreamObserver<RemoteProto.RunReportExport> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                return core.exportRunReport(request.getRunId());
            });
        }

        @Override
        public void signalRun(RemoteProto.SignalRunRequest request, StreamObserver<RemoteProto.SignalRunResponse> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                return core.signalRun(request);
            });
        }

        @Override
        public void streamRunEvents(RemoteProto.StreamRunEventsRequest request, StreamObserver<RemoteProto.RunEvent> out) {
            try {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                core.streamRunEvents(request, (ServerCallStreamObserver<RemoteProto.RunEvent>) out);
            } catch (StatusRuntimeException refused) {
                out.onError(refused);
            } catch (RuntimeException e) {
                out.onError(RemoteErrors.refusal(
                        RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE, "the host failed unexpectedly: " + e.getClass().getSimpleName()));
            }
        }

        @Override
        public void cancelRun(RemoteProto.CancelRunRequest request, StreamObserver<RemoteProto.Run> out) {
            unary(out, () -> {
                admit(request.getHostInstanceId(), request.getRequiredFeaturesList());
                // The wait for the run to end is released by the client's cancellation like any other bounded wait.
                return cancellable(() -> core.cancelRun(request.getRunId()));
            });
        }
    }

    /** Accepted: the remote projection of the cluster mutation port. Same admission as the other session calls. */
    private static final class ClusterService extends ClusterGrpc.ClusterImplBase {
        private final HostCore core;

        ClusterService(HostCore core) {
            this.core = core;
        }

        @Override
        public void executeMutation(RemoteProto.ExecuteMutationRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.executeMutation(core.authorised(request.getSessionId(), secret()), request);
            });
        }

        @Override
        public void executeMutationWithResult(RemoteProto.ExecuteMutationRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                var required = new java.util.ArrayList<>(request.getRequiredFeaturesList());
                // A new operation is its own feature: an older host refuses it explicitly and never runs a plain mutation instead.
                if (!required.contains(HostCore.FEATURE_MUTATION_RESULTS)) required.add(HostCore.FEATURE_MUTATION_RESULTS);
                core.checkFeatures(required);
                return core.executeMutationWithResult(core.authorised(request.getSessionId(), secret()), request);
            });
        }
    }

    /** B5: the remote projection of the fault lifecycle. Same admission as the other session calls. */
    private static final class FaultsService extends FaultsGrpc.FaultsImplBase {
        private final HostCore core;

        FaultsService(HostCore core) {
            this.core = core;
        }

        @Override
        public void armFault(RemoteProto.ArmFaultRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                HostSession session = core.authorised(request.getSessionId(), secret());
                // The handle this creates outlives this call, so what it opens must not inherit this call's context: a
                // gRPC client call made under it is cancelled the moment this call completes.
                return detached(() -> core.arm(session, request));
            });
        }

        @Override
        public void disarmFault(RemoteProto.DisarmFaultRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.disarm(core.authorised(request.getSessionId(), secret()), request);
            });
        }

        @Override
        public void disarmAllFaults(RemoteProto.DisarmAllFaultsRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.disarmAll(core.authorised(request.getSessionId(), secret()), request);
            });
        }

        @Override
        public void releaseHold(RemoteProto.ReleaseHoldRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.release(core.authorised(request.getSessionId(), secret()), request);
            });
        }

        @Override
        public void waitFault(RemoteProto.WaitFaultRequest request, StreamObserver<RemoteProto.WaitFaultResponse> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                HostSession session = core.authorised(request.getSessionId(), secret());
                return cancellable(() -> core.waitFault(session, request));
            });
        }

        @Override
        public void getFault(RemoteProto.GetFaultRequest request, StreamObserver<RemoteProto.FaultStatus> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.faultStatus(core.authorised(request.getSessionId(), secret()), request);
            });
        }

        @Override
        public void armConnectionRule(RemoteProto.ArmConnectionRuleRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.armConnection(core.authorised(request.getSessionId(), secret()), request);
            });
        }

        @Override
        public void disarmConnectionRule(RemoteProto.DisarmConnectionRuleRequest request, StreamObserver<RemoteProto.Operation> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.disarmConnection(core.authorised(request.getSessionId(), secret()), request);
            });
        }

        @Override
        public void getConnectionRule(RemoteProto.GetConnectionRuleRequest request, StreamObserver<RemoteProto.ConnectionRuleStatus> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.connectionRuleStatus(core.authorised(request.getSessionId(), secret()), request);
            });
        }

        @Override
        public void listConnectionRules(RemoteProto.ListConnectionRulesRequest request, StreamObserver<RemoteProto.ListConnectionRulesResponse> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.listConnectionRules(core.authorised(request.getSessionId(), secret()));
            });
        }

        @Override
        public void waitConnectionRule(RemoteProto.WaitConnectionRuleRequest request, StreamObserver<RemoteProto.WaitConnectionRuleResponse> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                HostSession session = core.authorised(request.getSessionId(), secret());
                return cancellable(() -> core.waitConnectionRule(session, request));
            });
        }

        @Override
        public void listFaults(RemoteProto.ListFaultsRequest request, StreamObserver<RemoteProto.ListFaultsResponse> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.listFaults(core.authorised(request.getSessionId(), secret()));
            });
        }
    }

    private static final class EventsService extends EventsGrpc.EventsImplBase {
        private final HostCore core;

        EventsService(HostCore core) {
            this.core = core;
        }

        @Override
        public void await(RemoteProto.AwaitRequest request, StreamObserver<RemoteProto.AwaitResponse> out) {
            unary(out, () -> {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                return core.await(core.authorised(request.getSessionId(), secret()), request);
            });
        }

        @Override
        public void subscribe(RemoteProto.SubscribeRequest request, StreamObserver<RemoteProto.SubscribeResponse> out) {
            ServerCallStreamObserver<RemoteProto.SubscribeResponse> call = (ServerCallStreamObserver<RemoteProto.SubscribeResponse>) out;
            HostSession session = null;
            try {
                requireCredential();
                core.checkInstance(request.getHostInstanceId());
                core.checkFeatures(request.getRequiredFeaturesList());
                session = core.authorised(request.getSessionId(), secret());
                ReplayPosition position = HostCore.position(request);
                if (session.ended()) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED, "the session has ended");
                }
                if (!session.admitSubscription(core.limits().maxSubscriptionsPerSession())) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED,
                            "the session already has " + core.limits().maxSubscriptionsPerSession() + " observation streams");
                }
                StreamSubscriber subscriber = new StreamSubscriber(call, position, session);
                call.setOnCancelHandler(subscriber::cancelled);
                call.setOnReadyHandler(subscriber::ready);
                try {
                    session.handle().observations().events(position).subscribe(subscriber);
                } catch (RuntimeException e) {
                    subscriber.release();
                    throw e;
                }
            } catch (StatusRuntimeException refused) {
                out.onError(refused);
            } catch (BackendError e) {
                out.onError(RemoteErrors.refusal(RemoteErrors.detail(e)));
            } catch (RuntimeException e) {
                out.onError(RemoteErrors.refusal(
                        RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE, "the host failed unexpectedly: " + e.getClass().getSimpleName()));
            }
        }
    }

    /**
     * One observation stream: the host's subscription to the cluster, flow controlled end to end. Credit is granted to
     * the backend only as the client's transport can take events, so a slow client is back pressure, never memory. The
     * stream is contiguous or it ends: a skipped sequence is reported as lost evidence, never delivered around.
     */
    private static final class StreamSubscriber implements Flow.Subscriber<ScenarioEvent> {
        private static final int WINDOW = 16;

        private final ServerCallStreamObserver<RemoteProto.SubscribeResponse> call;
        private final ReplayPosition position;
        private final HostSession session;
        private final Object lock = new Object();
        private Flow.Subscription subscription;
        private long expected;
        private int owed;
        private boolean done;
        private boolean released;

        StreamSubscriber(ServerCallStreamObserver<RemoteProto.SubscribeResponse> call, ReplayPosition position, HostSession session) {
            this.call = call;
            this.position = position;
            this.session = session;
            this.expected = position instanceof ReplayPosition.From from ? from.sequence() : -1;
        }

        @Override
        public void onSubscribe(Flow.Subscription s) {
            synchronized (lock) {
                subscription = s;
                call.onNext(RemoteProto.SubscribeResponse.newBuilder()
                        .setSubscribed(RemoteProto.Subscribed.newBuilder().setNextCursor(Cursors.of(position)))
                        .build());
            }
            s.request(WINDOW);
        }

        @Override
        public void onNext(ScenarioEvent event) {
            boolean request = false;
            synchronized (lock) {
                if (done) {
                    return;
                }
                if (expected != -1 && event.sequence() != expected) {
                    done = true;
                    call.onNext(RemoteProto.SubscribeResponse.newBuilder()
                            .setLost(RemoteProto.Lost.newBuilder()
                                    .setRequestedCursor(Cursors.of(expected))
                                    .setOldestRetainedCursor(Cursors.of(event.sequence())))
                            .build());
                    call.onCompleted();
                    subscription.cancel();
                    releaseLocked();
                    return;
                }
                expected = event.sequence() + 1;
                call.onNext(RemoteProto.SubscribeResponse.newBuilder().setEvent(RemoteEvents.toWire(event)).build());
                if (call.isReady()) {
                    request = true;
                } else {
                    owed++;
                }
            }
            if (request) {
                subscription.request(1);
            }
        }

        /** The transport can take more: grant the credit that was held back. */
        void ready() {
            int grant = 0;
            synchronized (lock) {
                while (owed > 0 && !done && call.isReady()) {
                    owed--;
                    grant++;
                }
            }
            if (grant > 0 && subscription != null) {
                subscription.request(grant);
            }
        }

        @Override
        public void onError(Throwable error) {
            synchronized (lock) {
                if (done) {
                    return;
                }
                done = true;
                try {
                    if (error instanceof BackendError.ObservationLost lost) {
                        call.onNext(RemoteProto.SubscribeResponse.newBuilder()
                                .setLost(RemoteProto.Lost.newBuilder()
                                        .setRequestedCursor(Cursors.of(lost.requested()))
                                        .setOldestRetainedCursor(Cursors.of(lost.oldestRetained())))
                                .build());
                        call.onCompleted();
                    } else if (error instanceof BackendError backend) {
                        call.onError(RemoteErrors.refusal(RemoteErrors.detail(backend)));
                    } else {
                        call.onError(RemoteErrors.refusal(
                                RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE, "the observation stream failed: " + error));
                    }
                } finally {
                    releaseLocked();
                }
            }
        }

        @Override
        public void onComplete() {
            synchronized (lock) {
                if (done) {
                    return;
                }
                done = true;
                try {
                    call.onNext(RemoteProto.SubscribeResponse.newBuilder().setCompleted(RemoteProto.Completed.getDefaultInstance()).build());
                    call.onCompleted();
                } finally {
                    releaseLocked();
                }
            }
        }

        void cancelled() {
            Flow.Subscription s;
            synchronized (lock) {
                done = true;
                s = subscription;
                releaseLocked();
            }
            if (s != null) {
                s.cancel();
            }
        }

        void release() {
            synchronized (lock) {
                releaseLocked();
            }
        }

        private void releaseLocked() {
            if (!released) {
                released = true;
                session.releaseSubscription();
            }
        }
    }
}
