// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ReportStatus;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ScenarioExecutionServiceTest {

    private static final CapabilityId AFTER_APPLY = new CapabilityId("produce.after-apply-disconnect");

    private final RecordingBackend backend = new RecordingBackend();
    private final AtomicInteger runnerCalls = new AtomicInteger();
    private final ScenarioRunner runner = (scenario, session) -> {
        runnerCalls.incrementAndGet();
        return new ScenarioOutcome.Passed(List.of());
    };
    private final ScenarioExecutionService service = new ScenarioExecutionService(backend, runner);

    private static Scenario scenarioRequiring(CapabilityId... required) {
        return new Scenario(
                "ack-lost",
                new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)),
                Set.of(java.util.Arrays.stream(required)
                        .map(CapabilityRequirement::new)
                        .toArray(CapabilityRequirement[]::new)),
                List.of(),
                List.of(),
                Duration.ofSeconds(30));
    }

    @Test
    void preflightMissIsUnsupportedAndNothingIsProvisioned() {
        backend.preflightResult = new PreflightResult.Unsupported(Set.of(AFTER_APPLY), "no after-apply faults");

        ScenarioOutcome outcome = service.execute(scenarioRequiring(AFTER_APPLY));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            assertThat(unsupported.missing()).containsExactly(AFTER_APPLY);
        });
        assertThat(backend.startCalls).hasValue(0);
        assertThat(backend.armCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void runtimeMissIsUnsupportedAndTheSessionIsClosedWithoutArming() {
        // Preflight said yes, but the started session does not actually provide the capability.
        backend.sessionCapabilities = BackendCapabilities.none();

        ScenarioOutcome outcome = service.execute(scenarioRequiring(AFTER_APPLY));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.RUNTIME);
            assertThat(unsupported.missing()).containsExactly(AFTER_APPLY);
        });
        assertThat(backend.startCalls).hasValue(1);
        assertThat(backend.sessionsClosed).hasValue(1);
        assertThat(backend.armCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void supportedScenarioReachesTheRunnerAndTheSessionIsClosed() {
        backend.sessionCapabilities = BackendCapabilities.of(AFTER_APPLY);

        ScenarioOutcome outcome = service.execute(scenarioRequiring(AFTER_APPLY));

        assertThat(outcome.status()).isEqualTo(ReportStatus.PASSED);
        assertThat(runnerCalls).hasValue(1);
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void aRunnerReturningUnsupportedIsAnInfrastructureErrorSoItCannotBeSkipped() {
        ScenarioOutcome unsupported = new ScenarioOutcome.Unsupported(
                Set.of(AFTER_APPLY), UnsupportedStage.RUNTIME, "the runner gave up");
        ScenarioExecutionService returning = new ScenarioExecutionService(backend, (scenario, session) -> unsupported);

        ScenarioOutcome outcome = returning.execute(scenarioRequiring());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("Unsupported", "after negotiation succeeded"));
        assertThat(SuitePolicy.UNSUPPORTED_IS_SKIP.failsBuild(outcome)).isTrue();
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void aRunnerReturningInapplicableIsAnInfrastructureError() {
        ScenarioExecutionService returning = new ScenarioExecutionService(
                backend, (scenario, session) -> new ScenarioOutcome.Inapplicable("not on this release", List.of()));

        ScenarioOutcome outcome = returning.execute(scenarioRequiring());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void aRunnerReturningNothingIsAnInfrastructureError() {
        ScenarioExecutionService returning = new ScenarioExecutionService(backend, (scenario, session) -> null);

        assertThat(returning.execute(scenarioRequiring())).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
    }

    @Test
    void theOutcomesARunnerMayLegitimatelyReturnPassThroughUnchanged() {
        for (ScenarioOutcome given : List.<ScenarioOutcome>of(
                new ScenarioOutcome.Passed(List.of()),
                new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED, List.of(), "x"),
                new ScenarioOutcome.Invalid("x"),
                new ScenarioOutcome.Cancelled("x"),
                new ScenarioOutcome.InfrastructureError("x"))) {
            ScenarioExecutionService returning = new ScenarioExecutionService(backend, (scenario, session) -> given);

            assertThat(returning.execute(scenarioRequiring())).isEqualTo(given);
        }
    }

    @Test
    void sessionIsClosedWhenTheRunnerFails() {
        ScenarioExecutionService failing = new ScenarioExecutionService(backend, (scenario, session) -> {
            throw new BackendError.TransportFailure("connection lost", null);
        });

        ScenarioOutcome outcome = failing.execute(scenarioRequiring());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void aLostObservationEndsTheScenarioAsAnInfrastructureErrorNeverUnsupported() {
        ScenarioExecutionService losing = new ScenarioExecutionService(backend, (scenario, session) -> {
            throw new BackendError.ObservationLost(5, 40);
        });

        ScenarioOutcome outcome = losing.execute(scenarioRequiring());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("ObservationLost", "5", "40"));
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void startFailureIsAnInfrastructureErrorNotAPass() {
        backend.startFailure = new BackendError.Timeout("sidecar did not start");

        ScenarioOutcome outcome = service.execute(scenarioRequiring());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(outcome.status()).isEqualTo(ReportStatus.ERROR);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void cancellationIsReportedAsCancelled() {
        backend.startFailure = new BackendError.Cancelled("user cancelled");

        assertThat(service.execute(scenarioRequiring()).status()).isEqualTo(ReportStatus.CANCELLED);
    }

    @Test
    void capabilityMissingRaisedByTheBackendIsUnsupportedAtRuntime() {
        backend.startFailure = new BackendError.CapabilityMissing(Set.of(AFTER_APPLY), "cannot do it");

        ScenarioOutcome outcome = service.execute(scenarioRequiring());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.RUNTIME);
            assertThat(unsupported.missing()).containsExactly(AFTER_APPLY);
        });
    }

    // --- required capabilities are derived from the scenario, not just declared ---

    private static final FaultRule TIMEOUT_AFTER_APPLY = new FaultRule(
            new RuleId("ack-lost"),
            RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(3, OccurrenceScope.TOPIC_PARTITION)),
            RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
            new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT));

    private static final CapabilityId TIMEOUT_CAPABILITY =
            new CapabilityId("fault.after-apply-before-response.error.api-0.code-7");

    /** Declares no requirements at all: everything it needs must be derived from its steps. */
    private static Scenario scenarioInjectingATimeout() {
        return new Scenario(
                "ack-lost",
                new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)),
                Set.of(),
                List.of(new Step.Inject(TIMEOUT_AFTER_APPLY)),
                List.of(),
                Duration.ofSeconds(30));
    }

    @Test
    void preflightIsAskedAboutWhatTheStepsNeedEvenWhenTheScenarioDeclaresNothing() {
        service.execute(scenarioInjectingATimeout());

        assertThat(backend.lastRequired)
                .extracting(CapabilityRequirement::id)
                .containsExactlyInAnyOrder(CoreCapabilities.FAULT_ARMING, TIMEOUT_CAPABILITY);
    }

    @Test
    void aSessionLackingADerivedCapabilityIsUnsupportedAtRuntime() {
        backend.sessionCapabilities = BackendCapabilities.of(CoreCapabilities.FAULT_ARMING);

        ScenarioOutcome outcome = service.execute(scenarioInjectingATimeout());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.RUNTIME);
            assertThat(unsupported.missing()).containsExactly(TIMEOUT_CAPABILITY);
        });
        assertThat(runnerCalls).hasValue(0);
        assertThat(backend.armCalls).hasValue(0);
    }

    // --- a rejection after successful negotiation is a broken promise, not "unsupported" ---

    private ScenarioExecutionService runnerRejecting(CapabilityId... missing) {
        return new ScenarioExecutionService(backend, (scenario, session) -> {
            throw new BackendError.CapabilityMissing(Set.of(missing), "rejected while running");
        });
    }

    @Test
    void aCapabilityRejectedAfterNegotiationIsAnErrorNotUnsupported() {
        backend.sessionCapabilities = BackendCapabilities.of(CoreCapabilities.FAULT_ARMING, TIMEOUT_CAPABILITY);

        ScenarioOutcome outcome = runnerRejecting(TIMEOUT_CAPABILITY).execute(scenarioInjectingATimeout());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail())
                        .contains("after negotiation succeeded")
                        .contains(TIMEOUT_CAPABILITY.toString()));
        // The point of the distinction: a suite that skips unsupported scenarios must still fail on this.
        assertThat(SuitePolicy.UNSUPPORTED_IS_SKIP.failsBuild(outcome)).isTrue();
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void aRejectionOfACapabilityTheScenarioNeverRequiredIsAlsoAnErrorNotSkippable() {
        // The scenario is already running, so an operation that needed something it did not require
        // is a defect in the scenario, the runner or the backend. It must not be skippable.
        backend.sessionCapabilities = BackendCapabilities.of(AFTER_APPLY);
        CapabilityId neverRequired = new CapabilityId("something.the.scenario.did.not.require");

        ScenarioOutcome outcome = runnerRejecting(neverRequired).execute(scenarioRequiring(AFTER_APPLY));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("after negotiation succeeded").contains(neverRequired.toString()));
        assertThat(SuitePolicy.UNSUPPORTED_IS_SKIP.failsBuild(outcome)).isTrue();
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void aCapabilityRejectedDuringPreflightIsUnsupportedAtPreflight() {
        backend.preflightFailure = new BackendError.CapabilityMissing(Set.of(AFTER_APPLY), "cannot assess it");

        ScenarioOutcome outcome = service.execute(scenarioRequiring(AFTER_APPLY));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported ->
                assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));
        assertThat(backend.startCalls).hasValue(0);
    }
}
