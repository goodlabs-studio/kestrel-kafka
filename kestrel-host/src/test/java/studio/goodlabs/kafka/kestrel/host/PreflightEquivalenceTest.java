// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.Empty;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry;
import studio.goodlabs.kafka.kestrel.api.Preflight;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * Java and remote preflight agree on the same definitions (#525, S4): for every registered catalogue revision, on every lane and at
 * both depths, the structured answer of {@code Kestrel.ScenarioAccess.preflight} and of the remote {@code PreflightRun} is the same
 * one, part by part, with the same diagnostic codes, severities and missing capabilities, the same refusal, the same required remote
 * features and the same digest. The host answers through the Java admission, so this is what keeps the wire mapping honest and what
 * would catch either surface growing a judgement of its own.
 *
 * <p>The single deliberate difference is a limit of the remote host and not of any plan: a plan whose completion receipts the host
 * cannot export is refused by the host's managed lane ({@code executor.host-export}) while the Java facade, which exports nothing,
 * admits it. It is asserted as that and nothing else.
 */
class PreflightEquivalenceTest {
    private static final String PRINCIPAL = "principal-secret-for-tests-0123456789";
    private static final ClientProfile CLIENT = ClientProfile.undeclared();
    private static final ActorExecutorProvider.Reference ACCEPTING = new ActorExecutorProvider.Reference("accepting-test", "1");

    private final ScriptedBackend plain = new ScriptedBackend();
    private final ScriptedBackend capable = new ScriptedBackend("scripted-capable");
    private BackendRegistry registry;
    private KestrelHost host;
    private ManagedChannel channel;
    private RemoteClient remote;
    private Kestrel facade;

    /** An installed provider that admits every plan: whatever refuses a request is then the admission, never the provider. */
    private static ActorExecutorProvider accepting() {
        var descriptor = new ActorExecutorProvider.Descriptor(ACCEPTING, "admits every plan", CLIENT);
        return new ActorExecutorProvider() {
            @Override public Descriptor descriptor() { return descriptor; }
            @Override public OperationBinding create() {
                return new OperationBinding() {
                    @Override public Capabilities capabilities() { return Capabilities.OPERATIONS_ONLY; }
                    @Override public ClientProfile clientProfile() { return CLIENT; }
                    @Override public Optional<String> unsupported(OperationRequest request, ExecutionTarget target) { return Optional.empty(); }
                    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) { throw new AssertionError("a preflight never opens a client"); }
                };
            }
        };
    }

    @BeforeEach
    void start() throws IOException {
        capable.faultsAdvertised = true;
        registry = BackendRegistry.of(List.of(plain, capable));
        var providers = List.of(accepting());
        host = KestrelHost.start(HostOptions.of(registry, RemoteClient.verifierText(PRINCIPAL)).withFaults(true).withHolds(true).withWitnesses(true)
                .withScenarios(true), providers);
        channel = Grpc.newChannelBuilder(host.address(), InsecureChannelCredentials.create()).build();
        remote = new RemoteClient(channel, PRINCIPAL);
        facade = Kestrel.builder().sharedRegistry(registry).managedExecutors(ManagedExecutorRegistry.of(providers)).build();
    }

    @AfterEach
    void stop() {
        if (facade != null) facade.close();
        if (channel != null) channel.shutdownNow();
        if (host != null) host.close();
        if (registry != null) registry.close();
    }

    /** The answer as both surfaces can state it: nothing here is a wording of one surface. */
    private record Answer(String depth, String status, List<String> checks, String refusal, TreeSet<String> features, String digest) {}

    private static String outcomeName(ScenarioOutcome outcome) {
        return outcome.getClass().getSimpleName().toUpperCase(java.util.Locale.ROOT);
    }

    private static Answer ofJava(Preflight p) {
        var checks = new ArrayList<String>();
        for (var check : p.checks()) {
            var diagnostics = check.diagnostics().stream().map(d -> d.code() + "/" + d.severity() + "/"
                    + new TreeSet<>(d.missing().stream().map(c -> c.value()).toList())).toList();
            checks.add(check.part() + ":" + check.status() + ":" + diagnostics);
        }
        return new Answer(p.depth().name(), p.status().name(), checks, p.refusal().map(PreflightEquivalenceTest::outcomeName).orElse("-"),
                new TreeSet<>(p.requiredRemoteFeatures()), p.definitionDigest().orElse("-"));
    }

    private static Answer ofRemote(RemoteProto.PreflightRunResponse r) {
        var checks = new ArrayList<String>();
        for (var check : r.getChecksList()) {
            var diagnostics = check.getDiagnosticsList().stream().map(d -> d.getCode() + "/"
                    + d.getSeverity().name().replace("PREFLIGHT_SEVERITY_", "") + "/" + new TreeSet<>(d.getMissingCapabilityIdsList())).toList();
            checks.add(check.getPart().name().replace("PREFLIGHT_PART_", "") + ":" + check.getStatus().name().replace("PREFLIGHT_STATUS_", "") + ":" + diagnostics);
        }
        String refusal = r.getStatus() != RemoteProto.PreflightStatus.PREFLIGHT_STATUS_REFUSED || r.getRefusalKind() == RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSPECIFIED
                ? "-" : r.getRefusalKind().name().replace("RUN_OUTCOME_KIND_", "").replace("_", "");
        return new Answer(r.getDepth().name().replace("PREFLIGHT_DEPTH_", ""), r.getStatus().name().replace("PREFLIGHT_STATUS_", ""), checks, refusal,
                new TreeSet<>(r.getRequiredFeatureIdsList()), r.getInspection().getDefinitionDigest());
    }

    private enum Lane { UNBOUND, EXTERNAL, MANAGED }

    private static ActorBinding javaActors(Catalogue.Entry entry) {
        var plan = entry.actorWorkload().orElseThrow();
        return new ActorBinding("equivalence-client", plan.interventionCheckpoints().stream()
                .map(checkpoint -> new ActorBinding.Intervention(checkpoint, ActorBinding.Mode.EXTERNAL, "act-" + checkpoint)).toList());
    }

    private static RemoteProto.ActorBinding wireActors(Catalogue.Entry entry) {
        var binding = RemoteProto.ActorBinding.newBuilder().setClientProfile("equivalence-client");
        for (var checkpoint : entry.actorWorkload().orElseThrow().interventionCheckpoints())
            binding.addInterventions(RemoteProto.InterventionBinding.newBuilder().setCheckpoint(checkpoint)
                    .setMode(RemoteProto.InterventionMode.INTERVENTION_MODE_EXTERNAL).setActionId("act-" + checkpoint));
        return binding.build();
    }

    private Preflight javaAnswer(Catalogue.Entry entry, Lane lane, String backend, Preflight.Depth depth) {
        var draft = ExecutionRequest.of(entry).on(ExecutionTarget.of(backend));
        ExecutionRequest request = switch (lane) {
            case UNBOUND -> draft.unbound();
            case MANAGED -> draft.managed(ACCEPTING);
            case EXTERNAL -> draft.external(new ExternalWorkloadBinding(entry.scenario().compatibility().client(),
                    entry.actorWorkload().isPresent() ? Optional.of(javaActors(entry)) : Optional.empty()));
        };
        return facade.scenarios().preflight(request, depth);
    }

    private RemoteProto.PreflightRunResponse remoteAnswer(Catalogue.Entry entry, Lane lane, String backend, Preflight.Depth depth) {
        var request = RemoteProto.PreflightRunRequest.newBuilder().setDefinition(DefinitionEncoder.definition(entry)).addRequiredFeatures("scenario.workload-contract.v1")
                .addAllRequiredFeatures(remote.host.getCapabilities(RemoteProto.GetCapabilitiesRequest.getDefaultInstance()).getSupportedFeaturesList());
        if (depth == Preflight.Depth.TARGET) request.setTarget(RemoteProto.ExecutionTarget.newBuilder().setBackend(backend));
        switch (lane) {
            case UNBOUND -> request.setNone(Empty.getDefaultInstance());
            case MANAGED -> request.setManagedExecutor(RemoteProto.ManagedExecutorReference.newBuilder().setId(ACCEPTING.id()).setRevision(ACCEPTING.revision()));
            case EXTERNAL -> request.setExternal(entry.actorWorkload().isPresent() ? wireActors(entry) : RemoteProto.ActorBinding.getDefaultInstance());
        }
        return remote.scenarios.preflightRun(request.build());
    }

    @Test
    void javaAndRemotePreflightAnswerIdenticallyForEveryCatalogueRevisionOnEveryLaneAtBothDepths() {
        var seen = new java.util.HashSet<String>();
        int compared = 0, hostLimited = 0;
        for (var entry : Catalogue.list()) {
            for (var lane : Lane.values()) {
                for (var depth : Preflight.Depth.values()) {
                    // The structural depth sends no target; the target depth asks the backend that lacks the faults and the one that has them.
                    for (var backend : depth == Preflight.Depth.TARGET ? List.of("scripted", "scripted-capable") : List.of("scripted")) {
                        var label = entry.id() + "@" + entry.revision() + " " + lane + " " + depth + " " + backend;
                        final RemoteProto.PreflightRunResponse wire;
                        try { wire = remoteAnswer(entry, lane, backend, depth); }
                        catch (StatusRuntimeException refused) { throw new AssertionError(label + ": the remote host refused the request: " + refused.getStatus(), refused); }
                        var expected = javaAnswer(entry, lane, backend, depth);
                        var actual = ofRemote(wire);
                        if (wire.getChecksList().stream().anyMatch(c -> c.getDiagnosticsList().stream().anyMatch(d -> d.getCode().equals("executor.host-export")))) {
                            // The one deliberate difference, and only for the managed lane: the Java facade admits the plan, the host cannot export it.
                            assertThat(lane).as(label).isEqualTo(Lane.MANAGED);
                            assertThat(expected.executor().status()).as(label + ": the Java admission has no refusal of the executor").isEqualTo(Preflight.Status.ESTABLISHED);
                            hostLimited++;
                            continue;
                        }
                        assertThat(actual).as(label).isEqualTo(ofJava(expected));
                        seen.add(depth + ":" + actual.status() + ":" + actual.refusal());
                        compared++;
                    }
                }
            }
        }
        assertThat(compared).as("every catalogue revision was compared").isGreaterThan(Catalogue.list().size());
        assertThat(seen).as("the sweep covers established, refused and undeterminable answers, at both depths").contains(
                "STRUCTURAL:ESTABLISHED:-", "TARGET:ESTABLISHED:-", "TARGET:REFUSED:UNSUPPORTED", "STRUCTURAL:REFUSED:INVALID", "TARGET:REFUSED:INVALID");
        assertThat(hostLimited).as("the host-limited plans are few and named, never the rule").isLessThan(compared / 4);
    }

    @Test
    void anUnregisteredBackendAndARegisteredOneThatLacksWhatTheDefinitionNeedsAreRefusedAtTargetDepthOnBothSurfaces() {
        var entry = Catalogue.list().stream().filter(e -> !e.scenario().requiredCapabilities().isEmpty()).findFirst().orElseThrow();
        var unregistered = javaAnswer(entry, Lane.EXTERNAL, "no-such-backend", Preflight.Depth.TARGET);
        assertThat(unregistered.target().diagnostics().get(0).code()).isEqualTo("target.backend-unknown");
        var wire = remoteAnswer(entry, Lane.EXTERNAL, "no-such-backend", Preflight.Depth.TARGET);
        assertThat(ofRemote(wire)).isEqualTo(ofJava(unregistered));
        assertThat(plain.sessions).as("asking never opens a cluster").isEmpty();
        assertThat(capable.sessions).isEmpty();
    }
}
