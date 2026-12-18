// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/** The managed provider boundary: exact registration, pure preflight, one runner, provenance of what was admitted. */
class ManagedProviderTest {
    private static final ActorExecutorProvider.Reference REF = new ActorExecutorProvider.Reference("test-executor", "1");

    private static ActorExecutorProvider provider(ActorExecutorProvider.Reference reference, Supplier<ExternalRunCases.ManagedExecutor> make) {
        var descriptor = new ActorExecutorProvider.Descriptor(reference, "test executor", ExternalRunCases.CLIENT);
        return new ActorExecutorProvider() {
            @Override public Descriptor descriptor() { return descriptor; }
            @Override public OperationBinding create() { return make.get(); }
        };
    }

    private static ActorExecutorProvider good() { return provider(REF, () -> new ExternalRunCases.ManagedExecutor(true, false, false, false, false)); }

    @Test void registrationIsExactLocalAndRefusesDuplicates() {
        assertThrows(IllegalArgumentException.class, () -> Kestrel.builder().actorExecutor(good()).actorExecutor(good()));
        assertThrows(IllegalArgumentException.class, () -> ManagedExecutorRegistry.of(List.of(good(), good())));
        var other = provider(new ActorExecutorProvider.Reference("a-executor", "2"),
                () -> new ExternalRunCases.ManagedExecutor(true, false, false, false, false));
        var registry = ManagedExecutorRegistry.of(List.of(good(), other));
        assertEquals(List.of("a-executor", "test-executor"), registry.descriptors().stream().map(d -> d.reference().id()).toList(),
                "a deterministic snapshot sorted by reference");
        assertThrows(NoSuchElementException.class, () -> registry.create(new ActorExecutorProvider.Reference("test-executor", "2")),
                "no automatic selection of another revision");
        assertTrue(ManagedExecutorRegistry.empty().descriptors().isEmpty());
        assertThrows(IllegalArgumentException.class, () -> new ActorExecutorProvider.Reference(" ", "1"));
    }

    @Test void aProviderWhoseExecutorProfileDiffersFromItsDeclarationIsRefusedBeforeAnyClientExists() throws Exception {
        var liar = new ActorExecutorProvider() {
            @Override public Descriptor descriptor() {
                return new Descriptor(REF, "declares one client", ClientProfile.declared("declared-client", java.util.Set.of()));
            }
            @Override public OperationBinding create() { return new ExternalRunCases.ManagedExecutor(true, false, false, false, false); }
        };
        var provider = new ExternalRunCases.Provider();
        try (var backends = BackendRegistry.of(List.of(provider));
                var kestrel = Kestrel.builder().sharedRegistry(backends).actorExecutor(liar).build()) {
            var request = ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(ExecutionTarget.of(provider.name())).managed(REF);
            assertThrows(IllegalStateException.class, () -> kestrel.scenarios().preflight(request));
            assertThrows(IllegalStateException.class, () -> kestrel.scenarios().start(request));
            assertEquals(0, provider.created.get());
        }
    }

    @Test void preflightIsPureAndReportsUnsupportedBeforeAnyBackendOrSession() throws Exception {
        var provider = new ExternalRunCases.Provider();
        var unsupported = new ActorExecutorProvider.Reference("unsupported", "1");
        var executors = new java.util.ArrayList<ExternalRunCases.ManagedExecutor>();
        try (var backends = BackendRegistry.of(List.of(provider));
                var kestrel = Kestrel.builder().sharedRegistry(backends).actorExecutor(good())
                        .actorExecutor(provider(unsupported, () -> {
                            var e = new ExternalRunCases.ManagedExecutor(true, false, false, false, true);
                            executors.add(e);
                            return e;
                        })).build()) {
            var target = ExecutionTarget.of(provider.name());
            assertEquals(2, kestrel.scenarios().executors().size());
            assertTrue(kestrel.scenarios().preflight(ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(target).managed(REF)).canProceed());
            var refused = kestrel.scenarios().preflight(ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(target).managed(unsupported)).refusalOutcome().orElseThrow();
            assertInstanceOf(ScenarioOutcome.Unsupported.class, refused);
            assertEquals(UnsupportedStage.PREFLIGHT, ((ScenarioOutcome.Unsupported) refused).stage());
            // An external intervention is the explicit consumer lane, never a managed run.
            assertInstanceOf(ScenarioOutcome.Unsupported.class,
                    kestrel.scenarios().preflight(ExecutionRequest.of(ExternalRunCases.definition()).on(target).managed(REF)).refusalOutcome().orElseThrow());
            // A definition with no typed actor plan is not a managed plan.
            var noPlan = ScenarioBuilder.named("no-plan").cluster(ExternalRunCases.definition().scenario().cluster())
                    .steps(new studio.goodlabs.kafka.kestrel.domain.scenario.Step.StartWorkload(), new studio.goodlabs.kafka.kestrel.domain.scenario.Step.AwaitWorkload())
                    .assertions(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1))
                    .deadline(ExternalRunCases.BOUND).buildExternalPortable();
            assertInstanceOf(ScenarioOutcome.Invalid.class, kestrel.scenarios().preflight(ExecutionRequest.of(noPlan).on(target).managed(REF)).refusalOutcome().orElseThrow());
            var missing = ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(target).managed(new ActorExecutorProvider.Reference("missing", "1"));
            var unknown = kestrel.scenarios().preflight(missing);
            assertEquals(Preflight.Status.REFUSED, unknown.status());
            assertEquals("executor.unknown", unknown.binding().diagnostics().get(0).code());
            assertEquals(Optional.empty(), unknown.refusalOutcome(), "no run can come from it: a start throws");
            assertThrows(NoSuchElementException.class, () -> kestrel.scenarios().start(missing));
            assertEquals(0, provider.created.get(), "no backend was created");
            assertTrue(executors.stream().allMatch(e -> e.opened.get() == 0), "no client session was opened");
        }
    }

    @Test void aManagedRunUsesTheSharedRunnerAndRecordsProvenanceThatSurvivesClose() throws Exception {
        var provider = new ExternalRunCases.Provider();
        var secret = new ExecutionTarget(provider.name(), Map.of("password", "s3cret-value"));
        try (var backends = BackendRegistry.of(List.of(provider));
                var kestrel = Kestrel.builder().sharedRegistry(backends).actorExecutor(good()).build()) {
            var policy = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
            RunProvenance recorded;
            try (var run = kestrel.scenarios().start(ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(secret).policy(policy).managed(REF))) {
                var result = run.await(ExternalRunCases.BOUND);
                assertInstanceOf(ScenarioOutcome.Passed.class, result.scenario().outcome());
                assertTrue(result.report().isPresent() && result.judgedEvidence().isPresent());
                recorded = run.provenance();
            }
            assertEquals("managed-control", recorded.definitionName());
            assertEquals(Optional.empty(), recorded.revision(), "an authored definition has no catalogue revision");
            assertEquals(DefinitionDigest.of(ExternalRunCases.managedDefinition()), recorded.definitionDigest(), "the canonical definition digest");
            assertEquals(provider.name(), recorded.backend());
            assertEquals(Optional.empty(), recorded.implementationVersion(), "an unknown backend version is absent");
            assertEquals(Optional.of(good().descriptor()), recorded.managedExecutor());
            assertFalse(recorded.toString().contains("s3cret-value"), "target options never appear in provenance");
            assertEquals(1, provider.created.get());
        }
    }

    @Test void aRunRecordsTheCanonicalDigestOfItsDefinitionAndTheVersionItsBackendReports() throws Exception {
        var provider = new ExternalRunCases.Provider();
        provider.version = Optional.of("7.1.0");
        try (var backends = BackendRegistry.of(List.of(provider));
                var kestrel = Kestrel.builder().sharedRegistry(backends).actorExecutor(good()).build()) {
            var target = ExecutionTarget.of(provider.name());
            var definition = ExternalRunCases.managedDefinition();
            var managed = kestrel.scenarios().start(ExecutionRequest.of(definition).on(target).managed(REF));
            try {
                var result = managed.await(ExternalRunCases.BOUND);
                assertEquals(result.provenance(), managed.provenance(), "frozen result and handle agree");
                var provenance = result.provenance();
                assertTrue(provenance.definitionDigest().orElseThrow().matches("sha-256:[0-9a-f]{64}"));
                assertEquals(DefinitionDigest.of(definition), provenance.definitionDigest());
                assertEquals(Optional.of("7.1.0"), provenance.implementationVersion(), "the version the backend reports");
                managed.close();
                assertEquals(Optional.of("7.1.0"), result.provenance().implementationVersion(), "frozen on the result after close");
                assertEquals(result.provenance(), managed.provenance(), "handle still exposes the frozen value after close");
            } finally {
                managed.close();
            }
            var entry = kestrel.catalogue().instantiate(new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5"), Arguments.of("topic", "orders"));
            try (var run = kestrel.scenarios().startExternal(ExecutionRequest.of(entry).on(target).external(ExternalWorkloadBinding.untyped(ExternalRunCases.CLIENT)))) {
                assertEquals(DefinitionDigest.of(entry), run.provenance().definitionDigest(), "a catalogue entry's digest is of the entry's own definition");
                assertNotEquals(DefinitionDigest.of(entry.definition()), run.provenance().definitionDigest(), "not of its anonymous definition");
            }
        }
    }

    @Test void aBackendThatDoesNotKnowItsVersionLeavesItAbsentNotBlank() throws Exception {
        var provider = new ExternalRunCases.Provider();
        try (var backends = BackendRegistry.of(List.of(provider));
                var kestrel = Kestrel.builder().sharedRegistry(backends).actorExecutor(good()).build()) {
            try (var run = kestrel.scenarios().start(ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(ExecutionTarget.of(provider.name())).managed(REF))) {
                run.await(ExternalRunCases.BOUND);
                assertEquals(Optional.empty(), run.provenance().implementationVersion());
            }
            assertEquals(1, provider.created.get(), "the backend was created, and is the one that does not know");
        }
    }

    @Test void aCatalogueEntryKeepsItsExactRevisionAndBoundParametersAndAnUnsupportedPlanIsATerminalRunWithoutProvisioning() throws Exception {
        var provider = new ExternalRunCases.Provider();
        var unsupported = new ActorExecutorProvider.Reference("unsupported", "1");
        try (var backends = BackendRegistry.of(List.of(provider));
                var kestrel = Kestrel.builder().sharedRegistry(backends)
                        .actorExecutor(provider(unsupported, () -> new ExternalRunCases.ManagedExecutor(true, false, false, false, true))).build()) {
            var target = ExecutionTarget.of(provider.name());
            var entry = kestrel.catalogue().instantiate(new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5"), Arguments.of("topic", "orders"));
            try (var run = kestrel.scenarios().start(ExecutionRequest.of(entry).on(target).managed(unsupported))) {
                var result = run.await(ExternalRunCases.BOUND);
                assertInstanceOf(ScenarioOutcome.Unsupported.class, result.scenario().outcome());
                var provenance = run.provenance();
                assertEquals("produce.before-apply-disconnect-idempotent", provenance.definitionName());
                assertEquals(Optional.of("5"), provenance.revision());
                assertEquals(Map.of("topic", "orders"), provenance.parameters());
                assertEquals(Optional.of(kestrel.scenarios().executors().get(0)), provenance.managedExecutor());
            }
            assertEquals(0, provider.created.get(), "an unsupported managed plan provisions nothing");
            try (var run = kestrel.scenarios().startExternal(ExecutionRequest.of(entry).on(target).external(ExternalWorkloadBinding.untyped(ExternalRunCases.CLIENT)))) {
                var provenance = run.provenance();
                assertEquals(Optional.of("5"), provenance.revision());
                assertEquals(Map.of("topic", "orders"), provenance.parameters());
                assertEquals(Optional.empty(), provenance.managedExecutor(), "the external lane has no provider");
            }
        }
    }

    @Test void anEntryThatOnlyCarriesACatalogueLabelIsRefusedNotRecordedAsCatalogueOrigin() throws Exception {
        var provider = new ExternalRunCases.Provider();
        try (var backends = BackendRegistry.of(List.of(provider));
                var kestrel = Kestrel.builder().sharedRegistry(backends).actorExecutor(good()).build()) {
            var target = ExecutionTarget.of(provider.name());
            var real = kestrel.catalogue().instantiate(new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5"), Arguments.none());
            var forged = new Catalogue.Entry(real.id(), real.revision(), real.description(), ExternalRunCases.managedDefinition(),
                    real.parameters(), real.arguments(), "plain", real.group(), real.instructions());
            assertThrows(IllegalArgumentException.class, () -> kestrel.scenarios().start(ExecutionRequest.of(forged).on(target).managed(REF)));
            var relabelled = new Catalogue.Entry(real.id(), "99", real.description(), real.definition(), real.parameters(), real.arguments(),
                    real.topic(), real.group(), real.instructions());
            assertThrows(IllegalArgumentException.class, () -> kestrel.scenarios().startExternal(ExecutionRequest.of(relabelled).on(target)
                    .external(ExternalWorkloadBinding.untyped(ExternalRunCases.CLIENT))));
            var defaultsDropped = new Catalogue.Entry(real.id(), real.revision(), real.description(), real.definition(), real.parameters(),
                    Map.of(), real.topic(), real.group(), real.instructions());
            assertThrows(IllegalArgumentException.class, () -> kestrel.scenarios().start(ExecutionRequest.of(defaultsDropped).on(target).managed(REF)),
                    "bound arguments must be the canonical ones, defaults included");
            assertEquals(0, provider.created.get());
        }
    }
}
