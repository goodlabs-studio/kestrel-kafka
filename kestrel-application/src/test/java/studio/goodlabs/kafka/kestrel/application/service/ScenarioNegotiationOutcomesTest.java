// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicAutoCreation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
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
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * Pins how the scenario path negotiates, before the gate it uses is shared with the cluster opener
 * (ADR-0014, #97): what is asked of the backend, in which order, and which outcome each way of
 * failing before the run produces. The refactor must leave every assertion here unchanged, and the
 * opener must reach the same answers for the same cluster specification.
 */
class ScenarioNegotiationOutcomesTest {

    private static final KafkaTarget TARGET = KafkaTarget.of(3, 7);
    private static final TopicSpec ORDERS = new TopicSpec("orders", 1);
    private static final CapabilityId TIMEOUT_CAPABILITY =
            new CapabilityId("fault.after-apply-before-response.error.api-0.code-7");

    private static final FaultRule TIMEOUT_AFTER_APPLY = new FaultRule(
            new RuleId("ack-lost"),
            RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(3, OccurrenceScope.TOPIC_PARTITION)),
            RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
            new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT));

    private final RecordingBackend backend = new RecordingBackend();
    private final AtomicInteger runnerCalls = new AtomicInteger();
    private final ScenarioExecutionService service = new ScenarioExecutionService(backend, (scenario, session) -> {
        runnerCalls.incrementAndGet();
        return new ScenarioOutcome.Passed(List.of());
    });

    private static Scenario on(ClusterSpecification cluster) {
        return new Scenario("negotiation", cluster, Set.of(), List.of(), List.of(), Duration.ofSeconds(30));
    }

    private static ClusterSpecification plain() {
        return new ClusterSpecification(3, List.of(ORDERS), TARGET);
    }

    private Set<CapabilityId> asked() {
        return backend.lastRequired.stream().map(CapabilityRequirement::id).collect(Collectors.toSet());
    }

    // --- the cluster specification itself derives requirements ---

    @Test
    void aSpecificationOnDefaultEndpointsWithPlainTopicsAsksForNoClusterCapability() {
        service.execute(on(plain()));

        // Preflight must really have run: lastRequired starts empty, so emptiness alone proves nothing.
        assertThat(backend.preflightCalls).hasValue(1);
        assertThat(runnerCalls).hasValue(1);
        assertThat(asked()).isEmpty();
    }

    @Test
    void nonDefaultEndpointsAskForClusterEndpoints() {
        service.execute(on(plain().withEndpoints(BrokerEndpoints.advertising("0.0.0.0", "kafka.test"))));

        assertThat(asked()).containsExactly(CoreCapabilities.CLUSTER_ENDPOINTS);
    }

    @Test
    void aTopicConfigurationAsksForTopicConfig() {
        service.execute(on(plain().withTopics(List.of(ORDERS.withConfig("retention.ms", "1000")))));

        assertThat(asked()).containsExactly(CoreCapabilities.TOPIC_CONFIG);
    }

    @Test
    void enabledAutoCreationAsksForTopicAutoCreate() {
        service.execute(on(plain().withAutoCreation(TopicAutoCreation.enabled(3))));

        assertThat(asked()).containsExactly(CoreCapabilities.TOPIC_AUTO_CREATE);
    }

    @Test
    void everyRequirementTheSpecificationDerivesIsAskedAtOnce() {
        service.execute(on(plain()
                .withEndpoints(BrokerEndpoints.advertising("0.0.0.0", "kafka.test"))
                .withTopics(List.of(ORDERS.withConfig("retention.ms", "1000")))
                .withAutoCreation(TopicAutoCreation.enabled(1))));

        assertThat(asked())
                .containsExactlyInAnyOrder(
                        CoreCapabilities.CLUSTER_ENDPOINTS,
                        CoreCapabilities.TOPIC_CONFIG,
                        CoreCapabilities.TOPIC_AUTO_CREATE);
    }

    @Test
    void theRequirementsOfTheSpecificationAndOfTheStepsAreAskedTogether() {
        Scenario scenario = new Scenario(
                "negotiation",
                plain().withAutoCreation(TopicAutoCreation.enabled(1)),
                Set.of(),
                List.of(new Step.Inject(TIMEOUT_AFTER_APPLY)),
                List.of(),
                Duration.ofSeconds(30));

        service.execute(scenario);

        assertThat(asked())
                .containsExactlyInAnyOrder(
                        CoreCapabilities.FAULT_ARMING, TIMEOUT_CAPABILITY, CoreCapabilities.TOPIC_AUTO_CREATE);
    }

    @Test
    void aBackendThatCannotHonourTheSpecificationIsUnsupportedAtPreflightNamingIt() {
        backend.preflightResult = new PreflightResult.Unsupported(
                Set.of(CoreCapabilities.CLUSTER_ENDPOINTS, CoreCapabilities.TOPIC_CONFIG), "not offered");

        ScenarioOutcome outcome = service.execute(on(plain()
                .withEndpoints(BrokerEndpoints.advertising("0.0.0.0", "kafka.test"))
                .withTopics(List.of(ORDERS.withConfig("retention.ms", "1000")))));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            assertThat(unsupported.missing())
                    .containsExactlyInAnyOrder(CoreCapabilities.CLUSTER_ENDPOINTS, CoreCapabilities.TOPIC_CONFIG);
        });
        assertThat(backend.startCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aSessionThatLacksWhatTheSpecificationNeedsIsUnsupportedAtRuntimeAndClosed() {
        backend.sessionCapabilities = BackendCapabilities.none();

        ScenarioOutcome outcome = service.execute(on(plain().withAutoCreation(TopicAutoCreation.enabled(1))));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.RUNTIME);
            assertThat(unsupported.missing()).containsExactly(CoreCapabilities.TOPIC_AUTO_CREATE);
        });
        assertThat(backend.sessionsClosed).hasValue(1);
        assertThat(runnerCalls).hasValue(0);
    }

    // --- variants are selected first, and the specification's requirements apply to the selected one ---

    @Test
    void aVariantedScenarioAsksForTheSelectedVariantsStepsAndTheSpecificationsRequirements() {
        ScenarioVariant only = new ScenarioVariant(
                "only", CompatibilityRequirements.none(), List.of(new Step.Inject(TIMEOUT_AFTER_APPLY)));
        Scenario scenario = new Scenario(
                "negotiation",
                plain().withTopics(List.of(ORDERS.withConfig("retention.ms", "1000"))),
                Set.of(),
                List.of(),
                List.of(),
                Duration.ofSeconds(30),
                ScenarioCompatibility.none(),
                List.of(only));
        ClusterCompatibility promise =
                ClusterCompatibility.uniform(3, new CompatibilityProfile(new KafkaRelease(3, 7), Map.of(), Map.of()));
        backend.compatibilityResolution = new CompatibilityResolution.Presents(promise);
        backend.effectiveCompatibility = Optional.of(promise);

        service.execute(scenario);

        assertThat(asked())
                .containsExactlyInAnyOrder(CoreCapabilities.FAULT_ARMING, TIMEOUT_CAPABILITY, CoreCapabilities.TOPIC_CONFIG);
    }

    // --- every way of failing before the run has its own outcome ---

    @Test
    void cancellationDuringPreflightIsCancelledNotAnInfrastructureErrorAndNothingStarts() {
        backend.preflightFailure = new BackendError.Cancelled("interrupted while checking");

        ScenarioOutcome outcome = service.execute(on(plain()));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Cancelled.class, cancelled ->
                assertThat(cancelled.detail()).contains("interrupted while checking"));
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void anyOtherBackendErrorDuringPreflightIsAnInfrastructureErrorAndNothingStarts() {
        backend.preflightFailure = new BackendError.TransportFailure("control connection refused", null);

        ScenarioOutcome outcome = service.execute(on(plain()));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("TransportFailure").contains("control connection refused"));
        assertThat(backend.startCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aTimeoutStartingTheSessionIsAnInfrastructureErrorNeverUnsupported() {
        backend.startFailure = new BackendError.Timeout("the cluster did not come up");

        ScenarioOutcome outcome = service.execute(on(plain()));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void cancellationWhileTheRunnerIsExecutingIsCancelledAndTheSessionIsClosed() {
        ScenarioExecutionService cancelling = new ScenarioExecutionService(backend, (scenario, session) -> {
            throw new BackendError.Cancelled("stopped by the caller");
        });

        ScenarioOutcome outcome = cancelling.execute(on(plain()));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Cancelled.class);
        assertThat(backend.sessionsClosed).hasValue(1);
    }
}
