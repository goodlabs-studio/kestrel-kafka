// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureStatus;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KnownCompatibilityIds;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** ADR-0007: Kafka compatibility is settled before capabilities, and the promise is verified after start. */
class CompatibilityNegotiationTest {

    private static final CompatibilityRequirement CONSUMER_PROTOCOL =
            CompatibilityRequirement.Feature.enabled(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL);
    private static final KafkaApiKey API = KafkaApiKey.of(68);

    private final RecordingBackend backend = new RecordingBackend();
    private final AtomicInteger runnerCalls = new AtomicInteger();
    private final ScenarioRunner runner = (scenario, session) -> {
        runnerCalls.incrementAndGet();
        return new ScenarioOutcome.Passed(List.of());
    };

    /** A registry that states the consumer protocol feature as given, and nothing else. */
    private static CompatibilityRegistry registryStating(FeatureStatus status) {
        return target -> new CompatibilityProfile(
                target.release(), Map.of(), Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, status));
    }

    private ScenarioExecutionService service(CompatibilityRegistry registry) {
        return new ScenarioExecutionService(backend, runner, registry);
    }

    private static Scenario scenario(ScenarioCompatibility compatibility) {
        return new Scenario(
                "rebalance",
                new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(4, 0)),
                Set.of(),
                List.of(),
                List.of(),
                Duration.ofSeconds(30),
                compatibility);
    }

    private static ScenarioCompatibility requiring(CompatibilityRequirement... requirements) {
        return new ScenarioCompatibility(CompatibilityRequirements.of(requirements), ClientProfile.undeclared());
    }

    private static ClusterCompatibility presenting(FeatureStatus status) {
        return ClusterCompatibility.uniform(
                3,
                new CompatibilityProfile(
                        new KafkaRelease(4, 0),
                        Map.of(API, ApiVersionRange.of(0, 1)),
                        Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, status)));
    }

    @Test
    void aTargetThatLacksTheFeatureIsInapplicableAndTheBackendIsNeverAsked() {
        ScenarioOutcome outcome = service(registryStating(FeatureStatus.absent("shipped in 3.7")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Inapplicable.class, inapplicable -> {
            assertThat(inapplicable.evidence()).hasSize(1);
            assertThat(inapplicable.detail()).contains("ABSENT");
        });
        assertThat(backend.resolveCalls).hasValue(0);
        assertThat(backend.preflightCalls).hasValue(0);
        assertThat(backend.startCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aFeatureDisabledByConfigurationIsInapplicableAndNamesTheConfiguration() {
        ScenarioOutcome outcome = service(registryStating(FeatureStatus.disabled("group.version=0 set by the target")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Inapplicable.class, inapplicable ->
                assertThat(inapplicable.detail()).contains("DISABLED").contains("group.version=0"));
        assertThat(backend.resolveCalls).hasValue(0);
    }

    @Test
    void aSettledFeatureProceedsToBackendCompatibilityResolutionThenCapabilityPreflight() {
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presenting(FeatureStatus.enabled("backend presents it")));
        backend.effectiveCompatibility = Optional.of(presenting(FeatureStatus.enabled("running")));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(backend.resolveCalls).hasValue(1);
        assertThat(backend.preflightCalls).hasValue(1);
        assertThat(runnerCalls).hasValue(1);
    }

    @Test
    void aBackendThatDoesNotReportCompatibilityIsUnsupportedNotAssumedToSatisfy() {
        // The default ClusterBackend.resolveCompatibility reports nothing.
        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported ->
                assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));
        assertThat(backend.preflightCalls).hasValue(0);
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void aFeatureTheRegistryDoesNotKnowIsSettledByTheBackendBeforeAnythingIsProvisioned() {
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presenting(FeatureStatus.enabled("backend evidence")));
        backend.effectiveCompatibility = Optional.of(presenting(FeatureStatus.enabled("running")));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.unknown("not verified")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(backend.resolveCalls).hasValue(1);
    }

    @Test
    void anUnknownFeatureTheBackendDoesNotSettleIsUnsupportedAndNothingIsProvisioned() {
        // The backend promises a profile that says nothing about the feature.
        backend.compatibilityResolution = new CompatibilityResolution.Presents(
                ClusterCompatibility.uniform(3, CompatibilityProfile.ofRelease(new KafkaRelease(4, 0))));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.unknown("not verified")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            assertThat(unsupported.detail()).contains("INDETERMINATE");
        });
        assertThat(backend.startCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aBackendThatCannotPresentTheTargetIsUnsupportedNotInapplicable() {
        backend.compatibilityResolution = new CompatibilityResolution.Unsupported("only emulates 3.x");

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported ->
                assertThat(unsupported.detail()).contains("only emulates 3.x"));
    }

    @Test
    void aBackendPromiseThatContradictsTheRequirementIsUnsupported() {
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presenting(FeatureStatus.disabled("backend presents it off")));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void aSessionThatDeviatesFromThePromiseIsAnInfrastructureErrorNeverUnsupported() {
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presenting(FeatureStatus.enabled("promised")));
        backend.effectiveCompatibility = Optional.of(presenting(FeatureStatus.disabled("actually off")));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("deviates").contains("DISABLED"));
        assertThat(backend.sessionsClosed).hasValue(1);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aSessionThatReportsNoEffectiveProfileAfterPromisingOneIsAnInfrastructureError() {
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presenting(FeatureStatus.enabled("promised")));
        backend.effectiveCompatibility = Optional.empty();

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void anApiRangeRequirementIsSettledByBackendEvidenceAndVerifiedAtRuntime() {
        CompatibilityRequirement api = new CompatibilityRequirement.ApiVersions(API, ApiVersionRange.of(1, 3));
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presenting(FeatureStatus.enabled("promised")));
        backend.effectiveCompatibility = Optional.of(presenting(FeatureStatus.enabled("running")));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(api)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void anApiRangeTheBackendDoesNotCoverIsUnsupported() {
        CompatibilityRequirement api = new CompatibilityRequirement.ApiVersions(API, ApiVersionRange.of(5, 7));
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presenting(FeatureStatus.enabled("promised")));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(api)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(backend.startCalls).hasValue(0);
    }

    private static ClusterCompatibility presentingRelease(int brokers, KafkaRelease release) {
        return ClusterCompatibility.uniform(
                brokers,
                new CompatibilityProfile(
                        release,
                        Map.of(API, ApiVersionRange.of(0, 3)),
                        Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, FeatureStatus.enabled("promised"))));
    }

    private static ClusterCompatibility withBrokerIds(int... ids) {
        CompatibilityProfile profile = new CompatibilityProfile(
                new KafkaRelease(4, 0),
                Map.of(API, ApiVersionRange.of(0, 3)),
                Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, FeatureStatus.enabled("promised")));
        Map<BrokerId, CompatibilityProfile> brokers = new java.util.LinkedHashMap<>();
        for (int id : ids) {
            brokers.put(new BrokerId(id), profile);
        }
        return new ClusterCompatibility(brokers);
    }

    @Test
    void nonConsecutiveBrokerIdsAreAcceptedWhenCountAndReleaseMatch() {
        backend.compatibilityResolution = new CompatibilityResolution.Presents(withBrokerIds(11, 22, 33));
        backend.effectiveCompatibility = Optional.of(withBrokerIds(11, 22, 33));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(backend.startCalls).hasValue(1);
    }

    @Test
    void aSessionThatReplacesAPromisedBrokerIdIsAnInfrastructureError() {
        backend.compatibilityResolution = new CompatibilityResolution.Presents(withBrokerIds(11, 22, 33));
        backend.effectiveCompatibility = Optional.of(withBrokerIds(11, 44, 33));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aBackendPresentingAnotherReleaseThanRequestedIsUnsupportedBeforeProvisioning() {
        CompatibilityRequirement api = new CompatibilityRequirement.ApiVersions(API, ApiVersionRange.of(0, 3));
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presentingRelease(3, new KafkaRelease(3, 6)));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(api)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(((ScenarioOutcome.Unsupported) outcome).stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void aBackendPresentingFewerBrokersThanRequestedIsUnsupportedBeforeProvisioning() {
        CompatibilityRequirement api = new CompatibilityRequirement.ApiVersions(API, ApiVersionRange.of(0, 3));
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presentingRelease(1, new KafkaRelease(4, 0)));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(api)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void aSessionWithAnExtraBrokerBeyondThePromiseIsAnInfrastructureError() {
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presentingRelease(3, new KafkaRelease(4, 0)));
        backend.effectiveCompatibility = Optional.of(presentingRelease(4, new KafkaRelease(4, 0)));

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.enabled("registry")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test
    void aClientThatDoesNotSelectTheProtocolIsInapplicableEvenThoughTheBrokerSupportsIt() {
        ScenarioCompatibility needsClient = new ScenarioCompatibility(
                CompatibilityRequirements.of(
                        CONSUMER_PROTOCOL,
                        new CompatibilityRequirement.ClientMode(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL_CLIENT)),
                ClientProfile.declared("an older client", Set.of()));

        ScenarioOutcome outcome =
                service(registryStating(FeatureStatus.enabled("registry"))).execute(scenario(needsClient));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Inapplicable.class, inapplicable ->
                assertThat(inapplicable.detail()).contains("client mode"));
        assertThat(backend.resolveCalls).hasValue(0);
    }

    @Test
    void anUndeclaredClientCannotBeSettledByTheBackendAndIsUnsupported() {
        ScenarioCompatibility needsClient = requiring(
                new CompatibilityRequirement.ClientMode(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL_CLIENT));
        backend.compatibilityResolution =
                new CompatibilityResolution.Presents(presenting(FeatureStatus.enabled("promised")));

        ScenarioOutcome outcome =
                service(registryStating(FeatureStatus.enabled("registry"))).execute(scenario(needsClient));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported ->
                assertThat(unsupported.detail()).contains("client"));
        assertThat(backend.resolveCalls).hasValue(0);
    }

    @Test
    void aScenarioWithoutCompatibilityRequirementsNeverConsultsCompatibility() {
        ScenarioOutcome outcome = service(CompatibilityRegistry.knowingNothing())
                .execute(scenario(ScenarioCompatibility.none()));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(backend.resolveCalls).hasValue(0);
    }

    @Test
    void compatibilityIsSettledBeforeCapabilitiesSoAnInapplicableScenarioNeverReachesPreflight() {
        backend.preflightResult = new studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult.Unsupported(
                Set.of(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("x")), "would be unsupported");

        ScenarioOutcome outcome = service(registryStating(FeatureStatus.absent("old release")))
                .execute(scenario(requiring(CONSUMER_PROTOCOL)));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Inapplicable.class);
        assertThat(backend.preflightCalls).hasValue(0);
    }
}
