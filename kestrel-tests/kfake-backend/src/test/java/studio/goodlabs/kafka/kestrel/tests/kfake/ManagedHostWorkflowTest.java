// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;
import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.AbstractStub;
import io.grpc.stub.MetadataUtils;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutor;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.host.HostOptions;
import studio.goodlabs.kafka.kestrel.host.KestrelHost;
import studio.goodlabs.kafka.kestrel.host.wire.CatalogueGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.HostGrpc;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.host.wire.ScenariosGrpc;

/**
 * Managed reuse through the remote host, from the wire only: list providers, take a catalogue definition, preflight it, create
 * a managed run, observe it end, and read its provenance, typed completion and evidence. The host runs the real Kafka client
 * against the real kfake sidecar; the wire caller supplies no workload and signals nothing.
 */
class ManagedHostWorkflowTest {
    private static final String PRINCIPAL = "managed-host-principal";
    private static final String LOST_RESPONSE = "produce.before-apply-disconnect-idempotent";

    private static String verifier() throws Exception {
        return "sha-256:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(PRINCIPAL.getBytes(StandardCharsets.UTF_8)));
    }

    private record Wire(HostGrpc.HostBlockingStub host, CatalogueGrpc.CatalogueBlockingStub catalogue, ScenariosGrpc.ScenariosBlockingStub scenarios,
            List<String> features) {}

    private static <S extends AbstractStub<S>> S authed(S stub) {
        var headers = new Metadata();
        headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + PRINCIPAL);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    private interface Body { void run(Wire wire) throws Exception; }

    private static void withHost(List<ActorExecutorProvider> providers, Body body) throws Exception {
        try (BackendRegistry registry = BackendRegistry.discover();
                KestrelHost host = KestrelHost.start(HostOptions.of(registry, verifier()).withScenarios(true), providers)) {
            ManagedChannel channel = Grpc.newChannelBuilder(host.address(), InsecureChannelCredentials.create()).build();
            try {
                var hostStub = authed(HostGrpc.newBlockingStub(channel));
                var features = hostStub.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList();
                body.run(new Wire(hostStub, authed(CatalogueGrpc.newBlockingStub(channel)), authed(ScenariosGrpc.newBlockingStub(channel)), features));
            } finally {
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }

    private static RemoteProto.ErrorKind kindOf(Runnable call) {
        try { call.run(); }
        catch (StatusRuntimeException refused) {
            var detail = io.grpc.protobuf.StatusProto.fromThrowable(refused);
            if (detail != null) for (var any : detail.getDetailsList()) {
                try { return any.unpack(RemoteProto.ErrorDetail.class).getKind(); } catch (Exception ignored) { /* not our detail */ }
            }
            throw new AssertionError("refusal carried no typed detail: " + refused.getStatus(), refused);
        }
        throw new AssertionError("expected a refusal");
    }

    /** The catalogue scenario at exactly this (id, revision); there is no default revision. */
    private static RemoteProto.CatalogueScenario instantiate(Wire wire, String id, String revision) {
        return wire.catalogue().instantiateScenario(RemoteProto.InstantiateScenarioRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1").setId(id).setRevision(revision)
                .addAllRequiredFeatures(wire.features()).build());
    }

    private static RemoteProto.ScenarioDefinition definition(Wire wire, String id, String revision) {
        return instantiate(wire, id, revision).getDefinition();
    }

    private static RemoteProto.ExecutionTarget target() {
        return RemoteProto.ExecutionTarget.newBuilder().setBackend("kfake").putBackendOptions("executable", System.getProperty("kestrel.sidecar")).build();
    }

    /** The consumer-owned lane for a typed plan: an explicit binding naming the client that will drive it. */
    private static RemoteProto.CreateRunRequest external(String key, RemoteProto.ScenarioDefinition definition, Wire wire) {
        return RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(key).setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target())
                .setActorBinding(RemoteProto.ActorBinding.newBuilder().setClientProfile("consumer-client"))
                .addAllRequiredFeatures(wire.features()).build();
    }

    private static RemoteProto.ManagedExecutorReference reference() {
        return RemoteProto.ManagedExecutorReference.newBuilder().setId(KafkaActorExecutorProvider.REFERENCE.id())
                .setRevision(KafkaActorExecutorProvider.REFERENCE.revision()).build();
    }

    private static RemoteProto.Run await(Wire wire, String runId, Predicate<RemoteProto.Run> done) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        RemoteProto.Run run;
        do {
            run = wire.scenarios().getRun(RemoteProto.GetRunRequest.newBuilder().setRunId(runId).build());
            if (done.test(run)) return run;
            Thread.sleep(50);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("the run did not reach the awaited state in time: " + run);
    }

    @Test void aWireCallerReusesACatalogueScenarioThroughTheInstalledProvider() throws Exception {
        withHost(List.of(new KafkaActorExecutorProvider()), wire -> {
            assertThat(wire.features()).contains("scenario.managed-execution.v1");
            var providers = wire.scenarios().listManagedExecutors(RemoteProto.ListManagedExecutorsRequest.newBuilder()
                    .addRequiredFeatures("scenario.managed-execution.v1").build());
            assertThat(providers.getExecutorsList()).hasSize(1);
            assertThat(providers.getExecutors(0).getReference()).isEqualTo(reference());
            assertThat(providers.getExecutors(0).getClientProfile().getLibrary()).startsWith("apache-kafka-java/");

            var definition = definition(wire, LOST_RESPONSE, "4");
            var ready = wire.scenarios().preflightRun(RemoteProto.PreflightRunRequest.newBuilder().setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1")
                    .setTarget(target()).setManagedExecutor(reference()).addAllRequiredFeatures(wire.features()).build());
            // At target depth the host asked the real kfake backend its static question: established, never qualification.
            assertThat(ready.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_ESTABLISHED);
            assertThat(ready.getDepth()).isEqualTo(RemoteProto.PreflightDepth.PREFLIGHT_DEPTH_TARGET);
            assertThat(ready.getInspection().getDefinitionDigest()).isNotBlank();

            var request = RemoteProto.CreateManagedRunRequest.newBuilder().setIdempotencyKey("reuse-1").setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1")
                    .setTarget(target()).setExecutor(reference()).addAllRequiredFeatures(wire.features())
                    .setEvidencePolicy(RemoteProto.RunEvidencePolicy.RUN_EVIDENCE_POLICY_RETAIN_TERMINAL).build();
            var created = wire.scenarios().createManagedRun(request);
            assertThat(created.getState()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
            var runId = created.getCreateRun().getRunId();
            // A replay is the original operation, never a second run.
            assertThat(wire.scenarios().createManagedRun(request)).isEqualTo(created);

            var done = await(wire, runId, r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);
            assertThat(done.getOutcome().getKind()).as(done.getOutcome().getDetail()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED);
            assertThat(done.getBootstrapServersList()).as("the caller drives no workload, so nothing is published to it").isEmpty();
            assertThat(done.getExecution().getBackend()).isEqualTo("kfake");
            assertThat(done.getExecution().getManagedExecutor().getReference()).isEqualTo(reference());
            // The typed completion the provider actually produced is retained, with the independent evidence of the run.
            assertThat(done.hasActorReport()).isTrue();
            assertThat(done.getActorReport().getCompletedCount()).isEqualTo(definition.getWorkload().getActorPlan().getActionsCount());
            assertThat(done.hasEvidence()).isTrue();
            var export = wire.scenarios().exportRunReport(RemoteProto.ExportRunReportRequest.newBuilder().setRunId(runId).build());
            assertThat(export.getActorReport()).isEqualTo(done.getActorReport());

            // A managed run accepts no external signal, completion or receipt: it never waits for a consumer.
            assertThat(kindOf(() -> wire.scenarios().signalRun(RemoteProto.SignalRunRequest.newBuilder().setRunId(runId).addRequiredFeatures("scenario.signals.v1")
                    .setBareCompletion(RemoteProto.BareCompletion.getDefaultInstance()).build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT);
        });
    }

    @Test void theSameKeyWithAnotherModeOrProviderConflictsAndAnUnknownProviderCreatesNothing() throws Exception {
        withHost(List.of(new KafkaActorExecutorProvider()), wire -> {
            var definition = definition(wire, LOST_RESPONSE, "4");
            var managed = RemoteProto.CreateManagedRunRequest.newBuilder().setIdempotencyKey("conflict-1").setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1")
                    .setTarget(target()).setExecutor(reference()).addAllRequiredFeatures(wire.features()).build();
            var created = wire.scenarios().createManagedRun(managed);
            var runId = created.getCreateRun().getRunId();
            assertThat(kindOf(() -> wire.scenarios().createRun(external("conflict-1", definition, wire))))
                    .as("the external lane cannot reuse a managed key").isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
            assertThat(kindOf(() -> wire.scenarios().createManagedRun(managed.toBuilder().setExecutor(
                    RemoteProto.ManagedExecutorReference.newBuilder().setId("other").setRevision("1")).build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            assertThat(kindOf(() -> wire.scenarios().createManagedRun(managed.toBuilder().setIdempotencyKey("conflict-2").setExecutor(
                    reference().toBuilder().setRevision("2")).build()))).as("no automatic selection of another revision")
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND);
            await(wire, runId, r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);
            // The other direction: a key first used by CreateRun cannot become a managed run.
            wire.scenarios().createRun(external("external-1", definition, wire));
            assertThat(kindOf(() -> wire.scenarios().createManagedRun(managed.toBuilder().setIdempotencyKey("external-1").build())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST);
        });
    }

    @Test void aPlanTheProviderCannotExecuteIsUnsupportedAtPreflightAndATerminalUnsupportedRunNeverAPass() throws Exception {
        withHost(List.of(new KafkaActorExecutorProvider()), wire -> {
            var definition = definition(wire, "consumer.concurrent-produce-poll", "2");
            var preflight = wire.scenarios().preflightRun(RemoteProto.PreflightRunRequest.newBuilder().setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1")
                    .setTarget(target()).setManagedExecutor(reference()).addAllRequiredFeatures(wire.features()).build());
            assertThat(preflight.getStatus()).isEqualTo(RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED);
            assertThat(preflight.getRefusalKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
            assertThat(preflight.getRefusal().getStage()).isEqualTo(RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_PREFLIGHT);
            var created = wire.scenarios().createManagedRun(RemoteProto.CreateManagedRunRequest.newBuilder().setIdempotencyKey("unsupported-1")
                    .setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target()).setExecutor(reference()).addAllRequiredFeatures(wire.features()).build());
            var done = await(wire, created.getCreateRun().getRunId(), r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);
            assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
            assertThat(done.hasActorReport()).as("no completion is invented for a run that executed nothing").isFalse();
            assertThat(done.hasEvidence()).isFalse();
        });
    }

    @Test void aHostWithoutAProviderDoesNotAdvertiseOrServeManagedExecution() throws Exception {
        withHost(List.of(), wire -> {
            assertThat(wire.features()).doesNotContain("scenario.managed-execution.v1");
            assertThat(kindOf(() -> wire.scenarios().listManagedExecutors(RemoteProto.ListManagedExecutorsRequest.getDefaultInstance())))
                    .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
            assertThat(kindOf(() -> wire.scenarios().createManagedRun(RemoteProto.CreateManagedRunRequest.newBuilder().setIdempotencyKey("none")
                    .setExecutor(reference()).build()))).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSUPPORTED);
        });
    }

    /** An executor that holds its first action until the run is cancelled, then must be cleaned up and report nothing. */
    private static final class BlockingProvider implements ActorExecutorProvider {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch closed = new CountDownLatch(1);
        private final KafkaActorExecutor delegate = new KafkaActorExecutor();
        @Override public Descriptor descriptor() {
            return new Descriptor(new Reference("blocking-test", "1"), "holds its first action", delegate.clientProfile());
        }
        @Override public OperationBinding create() {
            return new OperationBinding() {
                @Override public ClientProfile clientProfile() { return delegate.clientProfile(); }
                @Override public Capabilities capabilities() { return Capabilities.OPERATIONS_ONLY; }
                @Override public java.util.Optional<String> unsupported(OperationRequest request, ExecutionTarget target) {
                    return delegate.unsupported(request, target);
                }
                @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
                    return new Session() {
                        @Override public void execute(studio.goodlabs.kafka.kestrel.domain.identity.ActionId ordinal, ActorWorkload.Action action) throws Exception {
                            entered.countDown();
                            new CountDownLatch(1).await();
                        }
                        @Override public List<WorkloadObservations> reports() { return List.of(); }
                        @Override public void close() { closed.countDown(); }
                    };
                }
            };
        }
    }

    @Test void cancellingAManagedRunStopsItsProviderCleansUpAndRetainsNoCompletion() throws Exception {
        var blocking = new BlockingProvider();
        withHost(List.of(blocking), wire -> {
            var definition = definition(wire, LOST_RESPONSE, "4");
            var ref = RemoteProto.ManagedExecutorReference.newBuilder().setId("blocking-test").setRevision("1").build();
            var created = wire.scenarios().createManagedRun(RemoteProto.CreateManagedRunRequest.newBuilder().setIdempotencyKey("cancel-1")
                    .setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target()).setExecutor(ref).addAllRequiredFeatures(wire.features()).build());
            var runId = created.getCreateRun().getRunId();
            assertThat(blocking.entered.await(60, TimeUnit.SECONDS)).as("the provider started its first action").isTrue();
            var cancelled = wire.scenarios().cancelRun(RemoteProto.CancelRunRequest.newBuilder().setRunId(runId).build());
            var done = await(wire, cancelled.getRunId(), r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);
            assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED);
            assertThat(blocking.closed.await(30, TimeUnit.SECONDS)).as("the provider session was cleaned up").isTrue();
            assertThat(done.hasActorReport()).isFalse();
        });
    }

    /** A provider that claims every plan, so that only the host's own limits decide what is admitted. */
    private static ActorExecutorProvider permissive() {
        var reference = new ActorExecutorProvider.Reference("permissive-test", "1");
        var descriptor = new ActorExecutorProvider.Descriptor(reference, "claims every plan", ClientProfile.undeclared());
        return new ActorExecutorProvider() {
            @Override public Descriptor descriptor() { return descriptor; }
            @Override public OperationBinding create() {
                return new OperationBinding() {
                    @Override public ClientProfile clientProfile() { return ClientProfile.undeclared(); }
                    @Override public Capabilities capabilities() { return Capabilities.OPERATIONS_ONLY; }
                    @Override public java.util.Optional<String> unsupported(OperationRequest request, ExecutionTarget target) { return java.util.Optional.empty(); }
                    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) { throw new AssertionError("a refused plan must never be provisioned or opened"); }
                };
            }
        };
    }

    @Test void aPlanWhoseCompletionTheHostCannotExportIsRefusedBeforeProvisioningAndTheCanonicalAdmissionIsNotNarrowed() throws Exception {
        withHost(List.of(permissive()), wire -> {
            var executor = RemoteProto.ManagedExecutorReference.newBuilder().setId("permissive-test").setRevision("1").build();
            var listed = wire.catalogue().listScenarioDescriptors(RemoteProto.ListScenarioDescriptorsRequest.newBuilder().addRequiredFeatures("scenario.workload-contract.v1").addAllRequiredFeatures(wire.features()).build());
            int refused = 0, admitted = 0;
            for (var entry : listed.getDescriptorsList()) {
                var known = studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.list().stream()
                        .filter(e -> e.id().equals(entry.getId()) && e.revision().equals(entry.getRevision())).findFirst().orElseThrow();
                if (known.actorWorkload().isEmpty()) continue;
                var request = RemoteProto.PreflightRunRequest.newBuilder().setDefinition(definition(wire, entry.getId(), entry.getRevision())).addRequiredFeatures("scenario.workload-contract.v1")
                        .setTarget(target()).setManagedExecutor(executor).addAllRequiredFeatures(wire.features()).build();
                var canonical = studio.goodlabs.kafka.kestrel.api.ManagedActorExecution.validate(known.definition(),
                        new ExecutionTarget("kfake", java.util.Map.of()),
                        permissive().create());
                if (canonical.isPresent()) continue; // not admitted by the canonical Java contract either
                var response = wire.scenarios().preflightRun(request);
                if (response.getStatus() == RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED) {
                    refused++;
                    assertThat(response.getRefusal().getStage()).isEqualTo(RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_PREFLIGHT);
                    assertThat(response.getRefusal().getDetail()).contains("cannot export");
                    // Creating the run is the same refusal as a terminal UNSUPPORTED run: nothing provisioned, nothing opened.
                    var created = wire.scenarios().createManagedRun(RemoteProto.CreateManagedRunRequest.newBuilder()
                            .setIdempotencyKey("refused-" + entry.getId() + "@" + entry.getRevision()).setDefinition(request.getDefinition()).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target())
                            .setExecutor(executor).addAllRequiredFeatures(wire.features()).build());
                    var done = await(wire, created.getCreateRun().getRunId(), r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);
                    assertThat(done.getOutcome().getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
                    assertThat(done.getBootstrapServersList()).isEmpty();
                    assertThat(done.hasActorReport()).as("no evidence was invented").isFalse();
                } else admitted++;
            }
            assertThat(refused).as("the catalogue has plans the Java contract admits but this host cannot export").isPositive();
            assertThat(admitted).as("exportable plans stay admitted").isPositive();
        });
    }

    /** The exact (id, revision) of every plan the shipped provider admits, from the executor itself, so this can never lag its admission. */
    private static List<studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.Reference> admittedByTheProvider() {
        var executor = new KafkaActorExecutor();
        var target = new ExecutionTarget("kfake", java.util.Map.of());
        return AdmittedPlans.of(e -> executor.unsupported(OperationRequest.of(e.definition()), target).isEmpty()).stream().map(AdmittedPlans.Plan::reference).toList();
    }

    /**
     * Admitted plans whose typed completion this host cannot export. Over the remote API such a plan is refused before
     * provisioning (never run, never passed) while the Java facade executes it, a Java/remote parity gap. It is empty now that
     * the host exports every receipt the executor produces; it stays as a guard so a plan admitted without host export must
     * be named here, visibly, rather than silently losing remote parity.
     */
    private static final java.util.Set<String> REFUSED_BY_THE_HOST = java.util.Set.<String>of();

    private static String label(studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.Reference ref) { return ref.id() + "@" + ref.revision(); }

    private static RemoteProto.PreflightRunResponse preflight(Wire wire, studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.Reference ref) {
        return wire.scenarios().preflightRun(RemoteProto.PreflightRunRequest.newBuilder().setDefinition(definition(wire, ref.id(), ref.revision())).addRequiredFeatures("scenario.workload-contract.v1")
                .setTarget(target()).setManagedExecutor(reference()).addAllRequiredFeatures(wire.features()).build());
    }

    /**
     * The remote sweep resolves each plan at its exact revision. A definition fetched at a fixed revision, or at the first revision of
     * its id, would make every revision of an id look alike; the revisions of one id are different definitions and must come back so.
     */
    @Test void aDefinitionIsInstantiatedAtItsExactRevisionNotAtTheFirstOfItsId() throws Exception {
        withHost(List.of(new KafkaActorExecutorProvider()), wire -> {
            var id = "consumer.offset-commit-after-apply-timeout";
            var revisions = studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.descriptors().stream()
                    .filter(d -> d.reference().id().equals(id)).map(d -> d.reference().revision()).toList();
            assertThat(revisions).as("an id with several registered revisions").hasSizeGreaterThan(1);
            var listed = new java.util.HashMap<String, String>();
            for (var revision : revisions) {
                listed.put(revision, studio.goodlabs.kafka.kestrel.definition.DefinitionDigest.of(
                        studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate(id, revision, java.util.Map.of())).orElseThrow());
            }
            var definitions = new java.util.ArrayList<RemoteProto.ScenarioDefinition>();
            for (var revision : revisions) {
                var scenario = instantiate(wire, id, revision);
                assertThat(scenario.getId()).isEqualTo(id);
                assertThat(scenario.getRevision()).as("the instantiated revision is the requested one").isEqualTo(revision);
                assertThat(scenario.getDefinitionDigest()).as("the digest the Java engine computes for " + id + "@" + revision)
                        .isNotEmpty().isEqualTo(listed.get(revision));
                definitions.add(scenario.getDefinition());
            }
            assertThat(new java.util.HashSet<>(definitions)).as("one distinct definition per revision of " + id).hasSameSizeAs(definitions);
            assertThat(new java.util.HashSet<>(listed.values())).as("one distinct digest per revision of " + id).hasSameSizeAs(revisions);
        });
    }

    @Test void everyPlanTheShippedProviderExecutesIsAdmittedByTheHostExceptTheTrackedExportGap() throws Exception {
        withHost(List.of(new KafkaActorExecutorProvider()), wire -> {
            var admitted = admittedByTheProvider();
            assertThat(admitted).as("the provider admits plans").isNotEmpty();
            var refused = new java.util.TreeSet<String>();
            for (var ref : admitted) {
                var id = label(ref);
                var result = preflight(wire, ref);
                if (result.getStatus() == RemoteProto.PreflightStatus.PREFLIGHT_STATUS_ESTABLISHED) continue;
                assertThat(result.getRefusal().getStage()).as(id).isEqualTo(RemoteProto.UnsupportedStage.UNSUPPORTED_STAGE_PREFLIGHT);
                assertThat(result.getRefusal().getDetail()).as(id).contains("cannot export the completion receipts");
                refused.add(id);
            }
            assertThat(refused).as("host-refused admitted plans, to be pinned: " + refused).isEqualTo(new java.util.TreeSet<>(REFUSED_BY_THE_HOST));
        });
    }

    /**
     * Java and remote parity for every admitted plan the host can serve: it runs each through the same provider and the verdict
     * rests on its independent witnesses, with the typed completion retained. A plan passing only through the Java facade does
     * not count; the plans the host refuses are pinned above, and a refused run is never a pass.
     */
    @Test void everyPlanTheShippedProviderExecutesAndTheHostServesPassesThroughTheRemoteHost() throws Exception {
        withHost(List.of(new KafkaActorExecutorProvider()), wire -> {
            for (var ref : admittedByTheProvider()) {
                var id = label(ref);
                if (REFUSED_BY_THE_HOST.contains(id)) {
                    var created = wire.scenarios().createManagedRun(RemoteProto.CreateManagedRunRequest.newBuilder().setIdempotencyKey("refused-" + id)
                            .setDefinition(definition(wire, ref.id(), ref.revision())).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target()).setExecutor(reference()).addAllRequiredFeatures(wire.features()).build());
                    var refused = await(wire, created.getCreateRun().getRunId(), r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);
                    assertThat(refused.getOutcome().getKind()).as(id).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
                    continue;
                }
                var definition = definition(wire, ref.id(), ref.revision());
                var created = wire.scenarios().createManagedRun(RemoteProto.CreateManagedRunRequest.newBuilder().setIdempotencyKey("parity-" + id)
                        .setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1").setTarget(target()).setExecutor(reference()).addAllRequiredFeatures(wire.features())
                        .setEvidencePolicy(RemoteProto.RunEvidencePolicy.RUN_EVIDENCE_POLICY_RETAIN_TERMINAL).build());
                var done = await(wire, created.getCreateRun().getRunId(), r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);
                assertThat(done.getOutcome().getKind()).as(id + ": " + done.getOutcome().getDetail())
                        .isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED);
                assertThat(done.hasEvidence()).as(id + " has judged evidence").isTrue();
                assertThat(done.getActorReport().getCompletedCount()).as(id).isEqualTo(definition.getWorkload().getActorPlan().getActionsCount());
            }
        });
    }
}
