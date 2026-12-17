// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * Preflight at target depth asks the ACTUAL backend registry and the backend's own static answer (is it registered, does it accept
 * the options, can it present the Kafka target, does it support every capability, fault and state read the definition requires),
 * and never opens a cluster. It is a refusal a start would end with, never qualification: it is the same question a run asks
 * before it provisions, so the two cannot disagree (#525, S4).
 */
class TargetPreflightTest {
    private static final ActorExecutorProvider.Reference REF = new ActorExecutorProvider.Reference("test-executor", "1");

    private static ActorExecutorProvider provider() {
        var descriptor = new ActorExecutorProvider.Descriptor(REF, "test executor", ExternalRunCases.CLIENT);
        return new ActorExecutorProvider() {
            @Override public Descriptor descriptor() { return descriptor; }
            @Override public OperationBinding create() { return new ExternalRunCases.ManagedExecutor(true, false, false, false, false); }
        };
    }

    private record Fixture(ExternalRunCases.Provider backend, BackendRegistry registry, Kestrel kestrel) implements AutoCloseable {
        static Fixture open() {
            var backend = new ExternalRunCases.Provider();
            var registry = BackendRegistry.of(List.of(backend));
            return new Fixture(backend, registry, Kestrel.builder().sharedRegistry(registry).actorExecutor(provider()).build());
        }
        ExecutionTarget target() { return ExecutionTarget.of(backend.name()); }
        @Override public void close() { kestrel.close(); registry.close(); }
    }

    private static studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario needingAFault() {
        var base = ExternalRunCases.definition().scenario();
        return ScenarioBuilder.named("needs-a-fault").cluster(base.cluster())
                .steps(new Step.Inject(new FaultRule(new RuleId("ack-lost"),
                        RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                        RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT))))
                .assertions(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1))
                .deadline(Duration.ofSeconds(20)).buildPortable();
    }

    @Test void aStructuralPreflightDoesNotTouchTheBackendAndSaysItsDepth() {
        try (var f = Fixture.open()) {
            var preflight = f.kestrel.scenarios().preflight(ExecutionRequest.of(needingAFault()).on(f.target()).unbound());
            assertEquals(Preflight.Depth.STRUCTURAL, preflight.depth());
            assertEquals(0, f.backend.created.get(), "no backend was created at the structural depth");
        }
    }

    @Test void aBackendThatCanBeAskedAndLacksACapabilityIsRefusedInTheTargetPartAndNothingIsStarted() throws Exception {
        try (var f = Fixture.open()) {
            var request = ExecutionRequest.of(needingAFault()).on(f.target()).unbound();
            var preflight = f.kestrel.scenarios().preflight(request, Preflight.Depth.TARGET);
            assertEquals(Preflight.Depth.TARGET, preflight.depth());
            assertEquals(Preflight.Status.REFUSED, preflight.status());
            assertEquals(Preflight.Status.ESTABLISHED, preflight.definition().status());
            assertEquals(Preflight.Status.REFUSED, preflight.target().status());
            var diagnostic = preflight.target().diagnostics().get(0);
            assertEquals("target.capability-missing", diagnostic.code());
            assertFalse(diagnostic.missing().isEmpty(), "it names what the backend lacks");
            var refusal = assertInstanceOf(ScenarioOutcome.Unsupported.class, preflight.refusalOutcome().orElseThrow());
            assertEquals(UnsupportedStage.PREFLIGHT, refusal.stage());
            assertEquals(1, f.backend.created.get(), "the registry was asked for the backend");
            assertEquals(0, f.backend.started.get(), "no cluster was opened");
            // The run asks the same question and ends with the outcome the preflight reported.
            try (var run = f.kestrel.scenarios().start(request)) {
                assertEquals(refusal, run.await(ExternalRunCases.BOUND).scenario().outcome());
            }
        }
    }

    @Test void aBackendThatSupportsTheDefinitionIsEstablishedAtTargetDepthNeverQualified() {
        try (var f = Fixture.open()) {
            var request = ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(f.target()).managed(REF);
            var preflight = f.kestrel.scenarios().preflight(request, Preflight.Depth.TARGET);
            assertEquals(Preflight.Status.ESTABLISHED, preflight.status());
            assertEquals(Preflight.Status.ESTABLISHED, preflight.target().status());
            assertEquals(List.of("target.static-only"), preflight.target().diagnostics().stream().map(Preflight.Diagnostic::code).toList(),
                    "it says that only the static answer was asked, never that the run will pass");
            assertEquals(Preflight.Severity.NOTICE, preflight.target().diagnostics().get(0).severity());
            assertTrue(preflight.canProceed());
            assertEquals(0, f.backend.started.get());
        }
    }

    @Test void aBackendNobodyRegisteredIsInvalidInTheTargetPartAndAStartEndsTheSameWay() throws Exception {
        try (var f = Fixture.open()) {
            var request = ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(ExecutionTarget.of("no-such-backend")).managed(REF);
            var preflight = f.kestrel.scenarios().preflight(request, Preflight.Depth.TARGET);
            assertEquals(Preflight.Status.REFUSED, preflight.target().status());
            assertEquals("target.backend-unknown", preflight.target().diagnostics().get(0).code());
            var refusal = assertInstanceOf(ScenarioOutcome.Invalid.class, preflight.refusalOutcome().orElseThrow());
            assertTrue(refusal.detail().contains("no-such-backend"));
            try (var run = f.kestrel.scenarios().start(request)) {
                assertEquals(refusal, run.await(ExternalRunCases.BOUND).scenario().outcome(), "a start ends with the refusal preflight reported");
            }
            // At the structural depth the registry is not consulted: the target remains undeterminable.
            var structural = f.kestrel.scenarios().preflight(request);
            assertEquals(Preflight.Status.UNDETERMINABLE, structural.status());
            assertEquals("target.not-asked", structural.target().diagnostics().get(0).code());
            assertTrue(structural.canProceed());
        }
    }

    @Test void aBackendThatRefusesItsOptionsIsInvalidInTheTargetPart() throws Exception {
        var refusing = new BackendProvider() {
            @Override public String name() { return "refusing"; }
            @Override public ClusterBackend create(Map<String, String> options) { throw new IllegalArgumentException("unknown option 'bogus'"); }
        };
        try (var registry = BackendRegistry.of(List.of(refusing)); var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(provider()).build()) {
            var request = ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(new ExecutionTarget("refusing", Map.of("bogus", "1"))).managed(REF);
            var preflight = kestrel.scenarios().preflight(request, Preflight.Depth.TARGET);
            assertEquals("target.backend-refused", preflight.target().diagnostics().get(0).code());
            var refusal = assertInstanceOf(ScenarioOutcome.Invalid.class, preflight.refusalOutcome().orElseThrow());
            try (var run = kestrel.scenarios().start(request)) {
                assertEquals(refusal, run.await(ExternalRunCases.BOUND).scenario().outcome());
            }
        }
    }

    @Test void aStructuralRefusalIsReportedAtTargetDepthWithoutAskingTheBackend() {
        try (var f = Fixture.open()) {
            var preflight = f.kestrel.scenarios().preflight(ExecutionRequest.of(ExternalRunCases.definition()).on(f.target()).unbound(), Preflight.Depth.TARGET);
            assertEquals(Preflight.Status.REFUSED, preflight.status());
            assertEquals(Preflight.Status.REFUSED, preflight.binding().status());
            assertEquals(0, f.backend.created.get(), "a request refused before the target is not sent to a backend");
        }
    }

    @Test void thePreflightStatesTheRemoteFeaturesTheRequestNeeds() {
        try (var f = Fixture.open()) {
            var managed = f.kestrel.scenarios().preflight(ExecutionRequest.of(ExternalRunCases.managedDefinition()).on(f.target()).managed(REF));
            assertTrue(managed.requiredRemoteFeatures().contains("scenario.actor-workload.v1"), "what the definition needs");
            assertTrue(managed.requiredRemoteFeatures().contains("scenario.managed-execution.v1"), "what the managed lane needs");
            var unbound = f.kestrel.scenarios().preflight(ExecutionRequest.of(needingAFault()).on(f.target()).unbound());
            assertFalse(unbound.requiredRemoteFeatures().contains("scenario.managed-execution.v1"));
            var invalid = f.kestrel.scenarios().preflight(ExecutionRequest.of(ExternalRunCases.definition()).on(f.target()).unbound());
            assertTrue(invalid.requiredRemoteFeatures().contains("scenario.actor-workload.v1"), "a refused binding still reports what the definition needs");
        }
    }
}
