// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import org.junit.jupiter.api.Tag;

/**
 * An execution request is judged as one value and nothing is provisioned to do it: the structured preflight names the part of the
 * request that is refused, a start repeats the same checks, and a preflight is never a token.
 */
@Tag("slice:S1")
class ExecutionRequestPreflightTest {
    private static final ActorExecutorProvider.Reference REF = new ActorExecutorProvider.Reference("test-executor", "1");
    private static final ActorExecutorProvider.Reference UNSUPPORTING = new ActorExecutorProvider.Reference("unsupporting", "1");

    private static ActorExecutorProvider provider(ActorExecutorProvider.Reference reference, Supplier<ExternalRunCases.ManagedExecutor> make) {
        var descriptor = new ActorExecutorProvider.Descriptor(reference, "test executor", ExternalRunCases.CLIENT);
        return new ActorExecutorProvider() {
            @Override public Descriptor descriptor() { return descriptor; }
            @Override public OperationBinding create() { return make.get(); }
        };
    }

    private record Fixture(ExternalRunCases.Provider backend, List<ExternalRunCases.ManagedExecutor> executors, BackendRegistry registry, Kestrel kestrel) implements AutoCloseable {
        static Fixture open() {
            var backend = new ExternalRunCases.Provider();
            var executors = new java.util.concurrent.CopyOnWriteArrayList<ExternalRunCases.ManagedExecutor>();
            var registry = BackendRegistry.of(List.of(backend));
            var kestrel = Kestrel.builder().sharedRegistry(registry)
                    .actorExecutor(provider(REF, () -> track(executors, new ExternalRunCases.ManagedExecutor(true, false, false, false, false))))
                    .actorExecutor(provider(UNSUPPORTING, () -> track(executors, new ExternalRunCases.ManagedExecutor(true, false, false, false, true))))
                    .build();
            return new Fixture(backend, executors, registry, kestrel);
        }
        private static ExternalRunCases.ManagedExecutor track(List<ExternalRunCases.ManagedExecutor> all, ExternalRunCases.ManagedExecutor executor) {
            all.add(executor);
            return executor;
        }
        ExecutionTarget target() { return ExecutionTarget.of(backend.name()); }
        void assertNothingProvisioned() {
            assertEquals(0, backend.created.get(), "no backend was created");
            assertEquals(0, backend.started.get(), "no cluster session was started");
            assertTrue(executors.stream().allMatch(e -> e.opened.get() == 0), "no client session was opened");
        }
        @Override public void close() { kestrel.close(); registry.close(); }
    }

    private static Preflight.Check part(Preflight preflight, Preflight.Part part) {
        return preflight.checks().stream().filter(check -> check.part() == part).findFirst().orElseThrow();
    }

    @Test void aWellFormedStructuralRequestIsUndeterminableAtTheTargetAndReportsWhatItWouldRun() {
        try (var f = Fixture.open()) {
            var request = ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(f.target()).managed(REF);
            var preflight = f.kestrel.scenarios().preflight(request);
            assertEquals(Preflight.Status.UNDETERMINABLE, preflight.status());
            assertEquals(Preflight.Status.ESTABLISHED, preflight.definition().status());
            assertEquals(Preflight.Status.ESTABLISHED, preflight.binding().status());
            assertEquals(Preflight.Status.ESTABLISHED, preflight.executor().status());
            assertEquals(Preflight.Status.UNDETERMINABLE, preflight.target().status());
            assertEquals("target.not-asked", preflight.target().diagnostics().get(0).code());
            assertTrue(preflight.canProceed());
            assertFalse(preflight.isRefused());
            assertTrue(preflight.canProceed());
            assertEquals(DefinitionDigest.of(ExternalRunCases.managedDefinition()), preflight.definitionDigest(), "the digest its run would report");
            assertEquals(f.kestrel.scenarios().inspect(ExternalRunCases.managedDefinition()), preflight.requirements().orElseThrow());
            f.assertNothingProvisioned();
        }
    }

    @Test void anInvalidDefinitionIsRefusedAsInvalidInTheDefinitionPartAndNothingElseIsJudged() {
        try (var f = Fixture.open()) {
            var bad = ScenarioBuilder.named("bad").cluster(ExternalRunCases.definition().scenario().cluster())
                    .steps(new Step.AwaitWorkload()).assertions(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1))
                    .deadline(ExternalRunCases.BOUND).buildExternalPortable();
            var preflight = f.kestrel.scenarios().preflight(ExecutionRequest.of(bad).on(f.target()).external(ExternalWorkloadBinding.untyped(ExternalRunCases.CLIENT)));
            assertEquals(Preflight.Status.REFUSED, preflight.status());
            assertEquals(Preflight.Status.REFUSED, preflight.definition().status());
            assertEquals("definition.invalid", preflight.definition().diagnostics().get(0).code());
            assertInstanceOf(ScenarioOutcome.Invalid.class, preflight.refusalOutcome().orElseThrow());
            assertEquals(Optional.empty(), preflight.requirements(), "a refused definition has no requirements to report");
            for (var later : List.of(Preflight.Part.BINDING, Preflight.Part.EXECUTOR, Preflight.Part.TARGET))
                assertEquals(Preflight.Status.UNDETERMINABLE, part(preflight, later).status(), later + " is not evaluated after a refused definition");
            f.assertNothingProvisioned();
        }
    }

    @Test void aPlanTheExecutorCannotHonourIsUnsupportedAtPreflightInTheExecutorPart() {
        try (var f = Fixture.open()) {
            var preflight = f.kestrel.scenarios().preflight(ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(f.target()).managed(UNSUPPORTING));
            assertEquals(Preflight.Status.REFUSED, preflight.status());
            assertEquals(Preflight.Status.ESTABLISHED, preflight.definition().status());
            assertEquals(Preflight.Status.ESTABLISHED, preflight.binding().status());
            assertEquals(Preflight.Status.REFUSED, preflight.executor().status());
            assertEquals("executor.unsupported", preflight.executor().diagnostics().get(0).code());
            var refusal = assertInstanceOf(ScenarioOutcome.Unsupported.class, preflight.refusalOutcome().orElseThrow());
            assertEquals(UnsupportedStage.PREFLIGHT, refusal.stage());
            f.assertNothingProvisioned();
        }
    }

    @Test void anUnknownExecutorIsABindingDiagnosticAndNoRunCanComeFromIt() {
        try (var f = Fixture.open()) {
            var request = ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(f.target()).managed(new ActorExecutorProvider.Reference("missing", "1"));
            var preflight = f.kestrel.scenarios().preflight(request);
            assertEquals(Preflight.Status.REFUSED, preflight.status());
            assertEquals(Preflight.Status.REFUSED, preflight.binding().status());
            assertEquals("executor.unknown", preflight.binding().diagnostics().get(0).code());
            assertTrue(preflight.isRefused());
            assertFalse(preflight.canProceed());
            assertEquals(Optional.empty(), preflight.refusalOutcome(), "starting it throws; it has no terminal scenario outcome");
            assertThrows(NoSuchElementException.class, () -> f.kestrel.scenarios().start(request));
            f.assertNothingProvisioned();
        }
    }

    @Test void aCombinationThatCannotBeExecutedIsRefusedInTheBindingPartAndAStartEndsInvalidWithoutProvisioning() throws Exception {
        try (var f = Fixture.open()) {
            // A declared workload with nothing to perform it, and a typed plan with an untyped binding: both are Invalid cells, not exceptions.
            var unbound = ExecutionRequest.of(ExternalRunCases.definition()).on(f.target()).unbound();
            var untyped = ExecutionRequest.of(ExternalRunCases.definition()).on(f.target()).external(ExternalWorkloadBinding.untyped(ExternalRunCases.CLIENT));
            var noPlan = ScenarioBuilder.named("no-plan").cluster(ExternalRunCases.definition().scenario().cluster())
                    .steps(new Step.StartWorkload(), new Step.AwaitWorkload())
                    .assertions(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1))
                    .deadline(ExternalRunCases.BOUND).buildExternalPortable();
            var managedWithoutPlan = ExecutionRequest.of(noPlan).on(f.target()).managed(REF);
            var nativeWorkloadOnPortable = new ExecutionRequest.Hosted<studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations>(
                    new DefinitionSource.Portable(ExternalRunCases.managedDefinition(), Optional.empty()), f.target(),
                    new HostedBinding.NativeWorkload<>(context -> { throw new AssertionError("must not run"); }), RunPolicy.defaults());
            for (var request : List.<ExecutionRequest>of(unbound, untyped, managedWithoutPlan, nativeWorkloadOnPortable)) {
                var preflight = f.kestrel.scenarios().preflight(request);
                assertEquals(Preflight.Status.REFUSED, preflight.status(), request.toString());
                assertEquals(Preflight.Status.REFUSED, preflight.binding().status(), request.toString());
                var refusal = assertInstanceOf(ScenarioOutcome.Invalid.class, preflight.refusalOutcome().orElseThrow());
                assertEquals(Preflight.Status.ESTABLISHED, preflight.definition().status(), "the definition itself is fine");
                if (request instanceof ExecutionRequest.Hosted<?> hosted) {
                    try (var run = f.kestrel.scenarios().start(hosted)) {
                        assertEquals(refusal, run.await(ExternalRunCases.BOUND).scenario().outcome(), "a start ends with the refusal preflight reported");
                    }
                } else {
                    try (var run = f.kestrel.scenarios().startExternal((ExecutionRequest.External) request)) {
                        assertEquals(refusal, run.await(ExternalRunCases.BOUND).scenario().outcome(), "a start ends with the refusal preflight reported");
                    }
                }
            }
            f.assertNothingProvisioned();
        }
    }

    @Test void aRequirementDecidedOnTheNegotiatedTargetIsUndeterminableNotARefusal() {
        try (var f = Fixture.open()) {
            var base = ExternalRunCases.managedDefinition();
            var needy = ScenarioBuilder.named("needs-the-negotiated-broker").cluster(base.scenario().cluster())
                    .steps(base.scenario().steps().toArray(new Step[0])).assertions(base.scenario().assertions().toArray(new Assertion[0]))
                    .deadline(base.scenario().deadline())
                    .compatibility(new ScenarioCompatibility(CompatibilityRequirements.of(
                            new CompatibilityRequirement.ApiVersions(KnownKafkaIds.PRODUCE, ApiVersionRange.of(3, 9))), ClientProfile.undeclared()))
                    .buildPortable(base.actorPlan().orElseThrow());
            var preflight = f.kestrel.scenarios().preflight(ExecutionRequest.of(needy).on(f.target()).managed(REF));
            assertEquals(Preflight.Status.UNDETERMINABLE, preflight.status());
            assertEquals(Preflight.Status.UNDETERMINABLE, preflight.target().status());
            assertEquals("target.negotiated", preflight.target().diagnostics().get(0).code());
            assertEquals(Optional.empty(), preflight.refusalOutcome(), "not a refusal: a start proceeds");
            f.assertNothingProvisioned();
        }
    }

    @Test void aStartRepeatsTheChecksAndTrustsNoPreflight() throws Exception {
        try (var f = Fixture.open()) {
            var request = ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(f.target()).managed(UNSUPPORTING);
            // Whatever an earlier look said, the run's own admission decides: the plan is refused again, terminally, before provisioning.
            try (var run = f.kestrel.scenarios().start(request)) {
                var outcome = run.await(ExternalRunCases.BOUND).scenario().outcome();
                assertEquals(f.kestrel.scenarios().preflight(request).refusalOutcome().orElseThrow(), outcome);
                assertInstanceOf(ScenarioOutcome.Unsupported.class, outcome);
            }
            f.assertNothingProvisioned();
        }
    }

    @Test void theTargetIsRequiredBeforeTheBindingIsChosen() {
        assertThrows(IllegalStateException.class, () -> ExecutionRequest.of(ExternalRunCases.managedDefinition()).managed(REF));
        assertThrows(IllegalStateException.class, () -> ExecutionRequest.of(ExternalRunCases.managedDefinition()).unbound());
        assertThrows(IllegalStateException.class, () -> ExecutionRequest.of(ExternalRunCases.managedDefinition()).external(ExternalWorkloadBinding.untyped(ExternalRunCases.CLIENT)));
    }

    @Test void thePolicyBoundsTheCleanupAndNeverTheOutcome() {
        assertEquals(RunPolicy.EvidenceRetention.SUMMARY_ONLY, RunPolicy.defaults().evidence());
        assertEquals(java.time.Duration.ofSeconds(15), RunPolicy.defaults().cleanupBound());
        assertThrows(IllegalArgumentException.class, () -> RunPolicy.defaults().withCleanupBound(java.time.Duration.ZERO));
        var request = ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(ExecutionTarget.of("x"))
                .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(REF);
        assertEquals(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE, request.policy().evidence());
    }

    @Test void anEntryDraftNamesItsVerifiedCatalogueOriginAndADefinitionBuiltByHandNamesNone() {
        var entry = studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate("produce.before-apply-disconnect-idempotent", "5", Map.of("topic", "orders"));
        var fromEntry = ExecutionRequest.of(entry).on(ExecutionTarget.of("x")).external(ExternalWorkloadBinding.untyped(ExternalRunCases.CLIENT));
        assertEquals(Optional.of(entry), fromEntry.definition().origin());
        var byHand = ExecutionRequest.of(entry.definition()).on(ExecutionTarget.of("x")).external(ExternalWorkloadBinding.untyped(ExternalRunCases.CLIENT));
        assertEquals(Optional.empty(), byHand.definition().origin());
    }
}
