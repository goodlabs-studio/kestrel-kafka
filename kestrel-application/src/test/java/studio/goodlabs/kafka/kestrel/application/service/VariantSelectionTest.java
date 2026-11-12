package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProtocolMode;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureStatus;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KnownCompatibilityIds;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.ReportStatus;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Coordinator-failure recovery has one contract and two protocol interactions (classic and KIP-848
 * consumer groups). The variant is selected from Kafka compatibility before anything is provisioned,
 * and capabilities are negotiated for the selected variant only (ADR-0007, #25).
 */
class VariantSelectionTest {

    private static final KafkaApiKey HEARTBEAT = KafkaApiKey.of(68);
    private static final KafkaApiKey JOIN_GROUP = KafkaApiKey.of(11);
    private static final ClientProtocolMode CONSUMER_MODE = KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL_CLIENT;
    private static final ClientProtocolMode CLASSIC_MODE = new ClientProtocolMode("classic");

    private static Step injectOn(KafkaApiKey api) {
        return new Step.Inject(new FaultRule(
                new RuleId("fault-" + api.value()),
                RequestSelector.of(api, "orders", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT)));
    }

    private static final ScenarioVariant CONSUMER = new ScenarioVariant(
            "consumer-protocol",
            CompatibilityRequirements.of(
                    CompatibilityRequirement.Feature.enabled(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL),
                    new CompatibilityRequirement.ClientMode(CONSUMER_MODE)),
            List.of(injectOn(HEARTBEAT)));
    private static final ScenarioVariant CLASSIC = new ScenarioVariant(
            "classic-protocol",
            CompatibilityRequirements.of(new CompatibilityRequirement.ClientMode(CLASSIC_MODE)),
            List.of(injectOn(JOIN_GROUP)));

    private final RecordingBackend backend = new RecordingBackend();
    private final AtomicInteger runnerCalls = new AtomicInteger();
    private ScenarioOutcome runnerOutcome = new ScenarioOutcome.Passed(List.of());
    private List<ScenarioEvent> trace = List.of();

    private final ScenarioRunner runner = (scenario, session) -> {
        runnerCalls.incrementAndGet();
        return runnerOutcome;
    };

    private ScenarioExecutionService service(FeatureStatus registryStates) {
        CompatibilityRegistry registry = target -> new CompatibilityProfile(
                target.release(), Map.of(), Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, registryStates));
        return new ScenarioExecutionService(backend, runner, registry, session -> trace);
    }

    private static Scenario scenario(Set<ClientProtocolMode> clientSelects, ScenarioVariant... variants) {
        return new Scenario(
                "coordinator-failure",
                new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(4, 0)),
                Set.of(),
                List.of(),
                List.of(),
                Duration.ofSeconds(30),
                new ScenarioCompatibility(
                        CompatibilityRequirements.none(), ClientProfile.declared("test-client", clientSelects)),
                List.of(variants));
    }

    private static ClusterCompatibility promising(FeatureStatus status) {
        return ClusterCompatibility.uniform(
                3,
                new CompatibilityProfile(
                        new KafkaRelease(4, 0),
                        Map.of(HEARTBEAT, ApiVersionRange.of(0, 1)),
                        Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, status)));
    }

    /** A backend that promises the given feature state, then runs a session that delivers exactly that. */
    private void backendPresenting(FeatureStatus status) {
        backend.compatibilityResolution = new CompatibilityResolution.Presents(promising(status));
        backend.effectiveCompatibility = Optional.of(promising(status));
        Set<CapabilityId> everything = new HashSet<>();
        for (ScenarioVariant variant : List.of(CONSUMER, CLASSIC)) {
            for (Step step : variant.steps()) {
                everything.addAll(step.requiredCapabilities());
            }
        }
        everything.add(CoreCapabilities.OBSERVATION);
        everything.add(ObservationCapabilities.REQUEST_OBSERVED);
        backend.sessionCapabilities = new BackendCapabilities(everything);
    }

    private Set<String> askedCapabilities() {
        Set<String> ids = new HashSet<>();
        for (CapabilityRequirement requirement : backend.lastRequired) {
            ids.add(requirement.id().value());
        }
        return ids;
    }

    // --- selection: classic versus KIP-848 ---

    @Test
    void aClassicClientSelectsTheClassicVariantAndBackendNegotiationSeesOnlyItsRequirements() {
        backendPresenting(FeatureStatus.enabled("promised"));

        ScenarioResult result = service(FeatureStatus.enabled("registry")).run(scenario(Set.of(CLASSIC_MODE), CONSUMER, CLASSIC));

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(result.selection()).hasValueSatisfying(selection -> {
            assertThat(selection.variant()).isEqualTo("classic-protocol");
            assertThat(selection.evidence()).isNotEmpty();
        });
        assertThat(askedCapabilities()).anyMatch(id -> id.contains("api-11")).noneMatch(id -> id.contains("api-68"));
    }

    @Test
    void aConsumerProtocolClientSelectsTheKip848VariantAndNeverAsksForTheClassicOnesCapabilities() {
        backendPresenting(FeatureStatus.enabled("promised"));

        ScenarioResult result =
                service(FeatureStatus.enabled("registry")).run(scenario(Set.of(CONSUMER_MODE), CONSUMER, CLASSIC));

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(result.selection().orElseThrow().variant()).isEqualTo("consumer-protocol");
        assertThat(askedCapabilities()).anyMatch(id -> id.contains("api-68")).noneMatch(id -> id.contains("api-11"));
    }

    @Test
    void theRunnerReceivesTheScenarioResolvedToTheSelectedVariant() {
        backendPresenting(FeatureStatus.enabled("promised"));
        List<Scenario> seen = new java.util.ArrayList<>();
        ScenarioExecutionService service = new ScenarioExecutionService(
                backend,
                (scenario, session) -> {
                    seen.add(scenario);
                    return new ScenarioOutcome.Passed(List.of());
                },
                target -> new CompatibilityProfile(target.release(), Map.of(), Map.of()),
                null);

        service.run(scenario(Set.of(CLASSIC_MODE), CONSUMER, CLASSIC));

        assertThat(seen).hasSize(1);
        assertThat(seen.get(0).variants()).isEmpty();
        assertThat(seen.get(0).steps()).isEqualTo(CLASSIC.steps());
    }

    // --- ambiguity, inapplicability, unresolved ---

    @Test
    void twoVariantsBothSatisfiedIsInvalidAndNothingIsAskedOrProvisioned() {
        backendPresenting(FeatureStatus.enabled("promised"));

        ScenarioOutcome outcome = service(FeatureStatus.enabled("registry"))
                .execute(scenario(Set.of(CLASSIC_MODE, CONSUMER_MODE), CONSUMER, CLASSIC));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("ambiguous").contains("consumer-protocol").contains("classic-protocol"));
        assertThat(outcome.status()).isEqualTo(ReportStatus.INVALID);
        assertThat(backend.resolveCalls).hasValue(0);
        assertThat(backend.preflightCalls).hasValue(0);
        assertThat(backend.startCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void noVariantApplyingIsInapplicableNotAWeakerRun() {
        backendPresenting(FeatureStatus.enabled("promised"));

        ScenarioResult result = service(FeatureStatus.absent("registry")).run(scenario(Set.of(CONSUMER_MODE), CONSUMER));

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Inapplicable.class);
        assertThat(result.selection()).isEmpty();
        assertThat(backend.startCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aFeatureTheRegistryCannotSettleIsSettledByTheBackendBeforeSelection() {
        // 3.x early access: the registry does not know. The backend presents it disabled, so only classic applies.
        backendPresenting(FeatureStatus.disabled("backend presents it off"));

        ScenarioResult result = service(FeatureStatus.unknown("early access"))
                .run(scenario(Set.of(CLASSIC_MODE, CONSUMER_MODE), CONSUMER, CLASSIC));

        assertThat(result.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(result.selection().orElseThrow().variant()).isEqualTo("classic-protocol");
        assertThat(backend.resolveCalls).hasValue(1);
    }

    @Test
    void aBackendPromiseCanMakeTwoVariantsBothApplyWhichIsInvalid() {
        backendPresenting(FeatureStatus.enabled("backend presents it on"));

        ScenarioOutcome outcome = service(FeatureStatus.unknown("early access"))
                .execute(scenario(Set.of(CLASSIC_MODE, CONSUMER_MODE), CONSUMER, CLASSIC));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void anIndeterminateVariantBlocksTheSatisfiedOneAndThereIsNoFallbackToIt() {
        // The backend cannot say whether the consumer protocol is on, so the classic variant (which applies)
        // is not run: the consumer variant might also apply, and picking classic would be a silent fallback.
        backendPresenting(FeatureStatus.unknown("backend cannot say"));

        ScenarioOutcome outcome = service(FeatureStatus.unknown("early access"))
                .execute(scenario(Set.of(CLASSIC_MODE, CONSUMER_MODE), CONSUMER, CLASSIC));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported ->
                assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));
        assertThat(backend.startCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aBackendThatCannotPresentTheTargetIsUnsupportedForAVariantedScenarioToo() {
        ScenarioOutcome outcome = service(FeatureStatus.unknown("early access"))
                .execute(scenario(Set.of(CLASSIC_MODE, CONSUMER_MODE), CONSUMER, CLASSIC));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void anUndeclaredClientLeavesEveryVariantUnresolvedAndTheBackendCannotSettleIt() {
        backendPresenting(FeatureStatus.enabled("promised"));
        Scenario undeclared = new Scenario(
                "coordinator-failure",
                new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(4, 0)),
                Set.of(),
                List.of(),
                List.of(),
                Duration.ofSeconds(30),
                ScenarioCompatibility.none(),
                List.of(CONSUMER, CLASSIC));

        ScenarioOutcome outcome = service(FeatureStatus.enabled("registry")).execute(undeclared);

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(backend.resolveCalls).hasValue(0);
        assertThat(backend.startCalls).hasValue(0);
    }

    // --- the runtime still guards the selection ---

    @Test
    void aSessionThatDeviatesFromThePromiseAfterSelectionIsAnInfrastructureError() {
        backendPresenting(FeatureStatus.enabled("promised"));
        backend.effectiveCompatibility = Optional.of(promising(FeatureStatus.disabled("drifted")));

        ScenarioOutcome outcome =
                service(FeatureStatus.enabled("registry")).execute(scenario(Set.of(CONSUMER_MODE), CONSUMER, CLASSIC));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aMissingCapabilityOfTheSelectedVariantIsUnsupportedAndNamesOnlyItsCapabilities() {
        backendPresenting(FeatureStatus.enabled("promised"));
        backend.preflightResult = new studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult.Unsupported(
                Set.of(CoreCapabilities.FAULT_ARMING), "no arming");

        ScenarioOutcome outcome =
                service(FeatureStatus.enabled("registry")).execute(scenario(Set.of(CLASSIC_MODE), CONSUMER, CLASSIC));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(askedCapabilities()).noneMatch(id -> id.contains("api-68"));
        assertThat(backend.startCalls).hasValue(0);
    }

    // --- runtime premises ---

    private static final ScenarioVariant CONSUMER_WITH_PREMISE = new ScenarioVariant(
            CONSUMER.name(),
            CONSUMER.applicability(),
            CONSUMER.steps(),
            List.of(new RuntimePremise.ApiVersionObserved(HEARTBEAT, ApiVersionRange.of(0, 1))));

    private static ScenarioEvent.RequestObserved observed(KafkaApiKey api, int version) {
        return new ScenarioEvent.RequestObserved(
                new EventId("e"), 1, Instant.EPOCH, new RequestId("r"), api, (short) version, 0, List.of(), false, Optional.empty());
    }

    @Test
    void aPremiseThatHeldLeavesThePassedOutcomeAlone() {
        backendPresenting(FeatureStatus.enabled("promised"));
        trace = List.of(observed(HEARTBEAT, 1));

        ScenarioOutcome outcome = service(FeatureStatus.enabled("registry"))
                .execute(scenario(Set.of(CONSUMER_MODE), CONSUMER_WITH_PREMISE, CLASSIC));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(askedCapabilities())
                .contains(CoreCapabilities.OBSERVATION.value(), ObservationCapabilities.REQUEST_OBSERVED.value());
    }

    @Test
    void aViolatedPremiseTurnsAPassIntoInvalidBecauseTheClientNeverUsedTheProtocol() {
        backendPresenting(FeatureStatus.enabled("promised"));
        trace = List.of(observed(JOIN_GROUP, 9));

        ScenarioOutcome outcome = service(FeatureStatus.enabled("registry"))
                .execute(scenario(Set.of(CONSUMER_MODE), CONSUMER_WITH_PREMISE, CLASSIC));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("premise"));
        assertThat(outcome.status()).isNotEqualTo(ReportStatus.PASSED);
    }

    @Test
    void aViolatedPremiseAlsoOverridesAFailureThatSaysNothingAboutTheProperty() {
        backendPresenting(FeatureStatus.enabled("promised"));
        trace = List.of();
        runnerOutcome = new ScenarioOutcome.Failed(
                studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason.ASSERTION_FAILED, List.of(), "x");

        ScenarioOutcome outcome = service(FeatureStatus.enabled("registry"))
                .execute(scenario(Set.of(CONSUMER_MODE), CONSUMER_WITH_PREMISE, CLASSIC));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
    }

    @Test
    void anOutcomeThatMeansTheRunDidNotCompleteIsNotReplacedByAPremiseCheck() {
        backendPresenting(FeatureStatus.enabled("promised"));
        trace = List.of();
        runnerOutcome = new ScenarioOutcome.Cancelled("stop");

        ScenarioOutcome outcome = service(FeatureStatus.enabled("registry"))
                .execute(scenario(Set.of(CONSUMER_MODE), CONSUMER_WITH_PREMISE, CLASSIC));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Cancelled.class);
    }

    @Test
    void premisesThatCannotBeVerifiedAreUnsupportedBeforeProvisioningNeverPassed() {
        backendPresenting(FeatureStatus.enabled("promised"));
        CompatibilityRegistry registry = target -> new CompatibilityProfile(
                target.release(),
                Map.of(),
                Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, FeatureStatus.enabled("registry")));
        ScenarioExecutionService noTrace = new ScenarioExecutionService(backend, runner, registry);

        ScenarioOutcome outcome = noTrace.execute(scenario(Set.of(CONSUMER_MODE), CONSUMER_WITH_PREMISE, CLASSIC));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported ->
                assertThat(unsupported.detail()).contains("premises"));
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void resolvingAVariantCannotDropItsPremisesNorTheObservationItNeeds() {
        Scenario resolved = scenario(Set.of(CONSUMER_MODE), CONSUMER_WITH_PREMISE, CLASSIC).resolve(CONSUMER_WITH_PREMISE);

        assertThat(resolved.premises()).isEqualTo(CONSUMER_WITH_PREMISE.premises());
        assertThat(resolved.requiredCapabilities())
                .extracting(CapabilityRequirement::id)
                .contains(CoreCapabilities.OBSERVATION, ObservationCapabilities.REQUEST_OBSERVED);
    }

    @Test
    void aPreResolvedScenarioIsRejectedAsInvalidSoItCannotBypassPremisesOrExactSelection() {
        backendPresenting(FeatureStatus.enabled("promised"));
        trace = List.of();
        Scenario resolved = scenario(Set.of(CONSUMER_MODE), CONSUMER_WITH_PREMISE, CLASSIC).resolve(CONSUMER_WITH_PREMISE);

        ScenarioOutcome outcome = service(FeatureStatus.enabled("registry")).execute(resolved);

        assertThat(resolved.isResolved()).isTrue();
        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("already resolved").contains("consumer-protocol"));
        assertThat(backend.resolveCalls).hasValue(0);
        assertThat(backend.startCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void resolvingOneOfTwoAmbiguousVariantsCannotTurnInvalidIntoPassed() {
        backendPresenting(FeatureStatus.enabled("promised"));
        ScenarioVariant twin = new ScenarioVariant(
                "consumer-protocol-twin", CONSUMER.applicability(), List.of(injectOn(HEARTBEAT)));
        Scenario ambiguous = scenario(Set.of(CONSUMER_MODE), CONSUMER, twin);
        ScenarioExecutionService service = service(FeatureStatus.enabled("registry"));

        assertThat(service.execute(ambiguous)).isInstanceOf(ScenarioOutcome.Invalid.class);
        assertThat(service.execute(ambiguous.resolve(CONSUMER))).isInstanceOf(ScenarioOutcome.Invalid.class);
        assertThat(service.execute(ambiguous.resolve(twin))).isInstanceOf(ScenarioOutcome.Invalid.class);
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void theRunnerStillReceivesTheResolvedPlanOfTheSelectedVariant() {
        backendPresenting(FeatureStatus.enabled("promised"));
        List<Scenario> seen = new java.util.ArrayList<>();
        ScenarioExecutionService service = new ScenarioExecutionService(
                backend,
                (scenario, session) -> {
                    seen.add(scenario);
                    return new ScenarioOutcome.Passed(List.of());
                },
                target -> new CompatibilityProfile(target.release(), Map.of(), Map.of()),
                null);

        service.run(scenario(Set.of(CLASSIC_MODE), CONSUMER, CLASSIC));

        assertThat(seen).singleElement().satisfies(plan -> assertThat(plan.isResolved()).isTrue());
    }

    @Test
    void aMalformedObservedVersionViolatesThePremiseInsteadOfThrowing() {
        backendPresenting(FeatureStatus.enabled("promised"));
        trace = List.of(observed(HEARTBEAT, -1));

        ScenarioOutcome outcome = service(FeatureStatus.enabled("registry"))
                .execute(scenario(Set.of(CONSUMER_MODE), CONSUMER_WITH_PREMISE, CLASSIC));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
    }
}
