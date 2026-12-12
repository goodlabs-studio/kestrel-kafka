// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicAutoCreation;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Opening a cluster directly (ADR-0014), tested against the recording backend so the public
 * behaviour is separate from how a backend process is launched. The central claim is that it
 * negotiates exactly as the scenario path does.
 */
class ClusterOpeningServiceTest {

    private static final KafkaTarget TARGET = KafkaTarget.of(4, 0);
    private static final CompatibilityRequirement CONSUMER_PROTOCOL =
            CompatibilityRequirement.Feature.enabled(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL);
    private static final KafkaApiKey API = KafkaApiKey.of(68);
    private static final CapabilityId EXTRA = new CapabilityId("produce.after-apply-disconnect");

    private static ClusterSpecification plain() {
        return new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), TARGET);
    }

    private static CompatibilityRegistry registryStating(FeatureStatus status) {
        return target -> new CompatibilityProfile(
                target.release(), Map.of(), Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, status));
    }

    private static ClusterCompatibility presenting(FeatureStatus status) {
        return ClusterCompatibility.uniform(
                3,
                new CompatibilityProfile(
                        new KafkaRelease(4, 0),
                        Map.of(API, ApiVersionRange.of(0, 1)),
                        Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, status)));
    }

    private static ScenarioCompatibility requiringConsumerProtocol() {
        return new ScenarioCompatibility(
                CompatibilityRequirements.of(CONSUMER_PROTOCOL), ClientProfile.undeclared());
    }

    // --- the opener and the scenario path decide the same, from the same specification ---

    /** What an attempt came to, comparable across the two entry points. */
    private record Shape(String kind, Set<CapabilityId> missing, String stage, String detail) {}

    private static Shape shapeOf(ScenarioOutcome outcome) {
        if (outcome instanceof ScenarioOutcome.Passed) {
            return new Shape("opened", Set.of(), "", "");
        }
        if (outcome instanceof ScenarioOutcome.Unsupported u) {
            return new Shape("unsupported", u.missing(), u.stage().name(), u.detail());
        }
        if (outcome instanceof ScenarioOutcome.Inapplicable i) {
            return new Shape("inapplicable", Set.of(), "", i.detail());
        }
        if (outcome instanceof ScenarioOutcome.Cancelled c) {
            return new Shape("cancelled", Set.of(), "", c.detail());
        }
        if (outcome instanceof ScenarioOutcome.InfrastructureError e) {
            return new Shape("infrastructure", Set.of(), "", e.detail());
        }
        throw new AssertionError("not a way to end before running: " + outcome);
    }

    private static Shape shapeOf(ClusterOpening opening) {
        if (opening instanceof ClusterOpening.Opened) {
            return new Shape("opened", Set.of(), "", "");
        }
        if (opening instanceof ClusterOpening.Unsupported u) {
            return new Shape("unsupported", u.missing(), u.stage().name(), u.detail());
        }
        if (opening instanceof ClusterOpening.Inapplicable i) {
            return new Shape("inapplicable", Set.of(), "", i.detail());
        }
        if (opening instanceof ClusterOpening.Cancelled c) {
            return new Shape("cancelled", Set.of(), "", c.detail());
        }
        return new Shape("infrastructure", Set.of(), "", ((ClusterOpening.InfrastructureError) opening).detail());
    }

    private static Set<CapabilityId> ids(Set<CapabilityRequirement> requirements) {
        return requirements.stream().map(CapabilityRequirement::id).collect(Collectors.toSet());
    }

    /**
     * Puts the same request to a scenario and to the opener, each on its own backend configured the
     * same way, and requires the same decision, the same questions asked of the backend, and the
     * same cleanup.
     */
    private void bothDecideAlike(
            ClusterRequest request, CompatibilityRegistry registry, Consumer<RecordingBackend> configure) {
        RecordingBackend forScenario = new RecordingBackend();
        RecordingBackend forOpener = new RecordingBackend();
        configure.accept(forScenario);
        configure.accept(forOpener);

        ScenarioOutcome ran = new ScenarioExecutionService(
                        forScenario, (scenario, session) -> new ScenarioOutcome.Passed(List.of()), registry)
                .execute(new Scenario(
                        "same-request",
                        request.cluster(),
                        request.requirements(),
                        List.of(),
                        List.of(),
                        Duration.ofSeconds(30),
                        request.compatibility()));
        ClusterOpening opened = new ClusterOpeningService(forOpener, registry).open(request);

        assertThat(shapeOf(opened)).isEqualTo(shapeOf(ran));
        assertThat(forOpener.resolveCalls.get()).isEqualTo(forScenario.resolveCalls.get());
        assertThat(forOpener.preflightCalls.get()).isEqualTo(forScenario.preflightCalls.get());
        assertThat(forOpener.startCalls.get()).isEqualTo(forScenario.startCalls.get());
        assertThat(ids(forOpener.lastRequired)).isEqualTo(ids(forScenario.lastRequired));
        // The scenario path closes its session when it is done; the opener's stays open for its caller.
        int ownedByCaller = opened instanceof ClusterOpening.Opened ? 1 : 0;
        assertThat(forOpener.sessionsClosed.get() + ownedByCaller).isEqualTo(forScenario.sessionsClosed.get());
    }

    @Test
    void aPlainClusterOnABackendThatOffersEverythingOpensAsAScenarioWouldRun() {
        bothDecideAlike(ClusterRequest.of(plain()), CompatibilityRegistry.knowingNothing(), backend -> {});
    }

    @Test
    void aPreflightRefusalIsTheSameDecision() {
        bothDecideAlike(
                ClusterRequest.of(plain()).requiring(EXTRA),
                CompatibilityRegistry.knowingNothing(),
                backend -> backend.preflightResult = new PreflightResult.Unsupported(Set.of(EXTRA), "no"));
    }

    @Test
    void aRuntimeRefusalOfWhatOnlyTheSpecificationDerivesIsTheSameDecision() {
        bothDecideAlike(
                ClusterRequest.of(plain().withEndpoints(BrokerEndpoints.advertising("0.0.0.0", "kafka.test"))
                        .withAutoCreation(TopicAutoCreation.enabled(1))),
                CompatibilityRegistry.knowingNothing(),
                backend -> backend.sessionCapabilities = BackendCapabilities.none());
    }

    @Test
    void aTargetThatCannotMeetTheRequirementsIsTheSameInapplicable() {
        bothDecideAlike(
                ClusterRequest.of(plain()).withCompatibility(requiringConsumerProtocol()),
                registryStating(FeatureStatus.absent("shipped in 3.7")),
                backend -> {});
    }

    @Test
    void aBackendThatCannotPresentTheTargetIsTheSameUnsupported() {
        bothDecideAlike(
                ClusterRequest.of(plain()).withCompatibility(requiringConsumerProtocol()),
                registryStating(FeatureStatus.enabled("registry")),
                backend -> {});
    }

    @Test
    void aSessionThatDeviatesFromThePromiseIsTheSameInfrastructureError() {
        bothDecideAlike(
                ClusterRequest.of(plain()).withCompatibility(requiringConsumerProtocol()),
                registryStating(FeatureStatus.enabled("registry")),
                backend -> {
                    backend.compatibilityResolution =
                            new CompatibilityResolution.Presents(presenting(FeatureStatus.enabled("promised")));
                    backend.effectiveCompatibility = Optional.of(presenting(FeatureStatus.disabled("deviates")));
                });
    }

    @Test
    void aSettledCompatibilityThatTheSessionDeliversOpens() {
        bothDecideAlike(
                ClusterRequest.of(plain()).withCompatibility(requiringConsumerProtocol()),
                registryStating(FeatureStatus.enabled("registry")),
                backend -> {
                    backend.compatibilityResolution =
                            new CompatibilityResolution.Presents(presenting(FeatureStatus.enabled("promised")));
                    backend.effectiveCompatibility = Optional.of(presenting(FeatureStatus.enabled("running")));
                });
    }

    @Test
    void cancellationDuringPreflightIsTheSameCancelled() {
        bothDecideAlike(
                ClusterRequest.of(plain()),
                CompatibilityRegistry.knowingNothing(),
                backend -> backend.preflightFailure = new BackendError.Cancelled("interrupted"));
    }

    @Test
    void aTransportFailureIsTheSameInfrastructureError() {
        bothDecideAlike(
                ClusterRequest.of(plain()),
                CompatibilityRegistry.knowingNothing(),
                backend -> backend.preflightFailure = new BackendError.TransportFailure("refused", null));
    }

    @Test
    void aTimeoutStartingTheSessionIsTheSameInfrastructureError() {
        bothDecideAlike(
                ClusterRequest.of(plain()),
                CompatibilityRegistry.knowingNothing(),
                backend -> backend.startFailure = new BackendError.Timeout("did not come up"));
    }

    // --- the outcomes themselves ---

    private final RecordingBackend backend = new RecordingBackend();
    private final ClusterOpeningService opener =
            new ClusterOpeningService(backend, CompatibilityRegistry.knowingNothing());

    @Test
    void aRefusalNamesWhatWasMissingAndWhereAndStartsNothing() {
        backend.preflightResult = new PreflightResult.Unsupported(Set.of(EXTRA), "no after-apply faults");

        ClusterOpening opening = opener.open(ClusterRequest.of(plain()).requiring(EXTRA));

        assertThat(opening).isInstanceOfSatisfying(ClusterOpening.Unsupported.class, unsupported -> {
            assertThat(unsupported.missing()).containsExactly(EXTRA);
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
        });
        assertThat(backend.startCalls).hasValue(0);
        assertThat(opening.opened()).isEmpty();
    }

    @Test
    void aClusterThatCannotBeOpenedIsNeverReportedAsOpened() {
        backend.sessionCapabilities = BackendCapabilities.none();

        ClusterOpening opening = opener.open(
                ClusterRequest.of(plain().withAutoCreation(TopicAutoCreation.enabled(1))));

        assertThat(opening).isInstanceOf(ClusterOpening.Unsupported.class);
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    // --- the handle ---

    private ClusterHandle opened() {
        backend.sessionCapabilities = BackendCapabilities.of(CoreCapabilities.FAULT_ARMING);
        return opener.open(ClusterRequest.of(plain())).opened().orElseThrow();
    }

    @Test
    void anOpenHandleSpeaksForTheSessionAndAddsNothing() {
        try (ClusterHandle handle = opened()) {
            assertThat(handle.id().value()).isEqualTo("recording-session");
            assertThat(handle.bootstrapEndpoints().addresses()).containsExactly("localhost:0");
            assertThat(handle.capabilities().supports(CoreCapabilities.FAULT_ARMING)).isTrue();
            assertThat(handle.compatibility()).isEmpty();
            handle.faults().arm(firstRule());
            assertThat(backend.armCalls).hasValue(1);
            assertThat(handle.faults().armed()).as("the ordinary path is tracked").containsExactly(firstRule().id());
        }
    }

    @Test
    void theRawFaultPortIsTheExplicitSpiAndWhatIsArmedThroughItIsNotTracked() {
        try (ClusterHandle handle = opened()) {
            handle.spi().rawFaults().arm(firstRule());

            assertThat(backend.armCalls).hasValue(1);
            assertThat(handle.faults().armed()).as("a raw rule is invisible to the ledger").isEmpty();
            assertThat(handle.faults().disarmAll().clean()).isTrue();
            assertThat(handle.spi().session()).isNotNull();
        }
    }

    @Test
    void closingReleasesTheSessionOnceAndIsIdempotent() {
        ClusterHandle handle = opened();

        handle.close();
        handle.close();

        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void anOpenHandleIsNotClosedByOpeningItAndItsSessionStaysOpen() {
        ClusterHandle handle = opened();

        assertThat(backend.sessionsClosed).hasValue(0);
        handle.close();
    }

    @Test
    void afterCloseThePortsThrowClosedAndWhatWasFixedAtOpenStaysReadable() {
        ClusterHandle handle = opened();
        handle.close();

        assertThatThrownBy(handle::faults).isInstanceOf(BackendError.Closed.class);
        assertThatThrownBy(handle::spi).isInstanceOf(BackendError.Closed.class);
        assertThatThrownBy(handle::mutations).isInstanceOf(BackendError.Closed.class);
        assertThatThrownBy(handle::observations).isInstanceOf(BackendError.Closed.class);
        assertThat(handle.id().value()).isEqualTo("recording-session");
        assertThat(handle.bootstrapEndpoints().addresses()).containsExactly("localhost:0");
    }

    @Test
    void aCloseThatFailsLeavesTheHandleOpenSoTheCallerCanReleaseTheSessionByTryingAgain() {
        ClusterHandle handle = opened();
        backend.closeFailures.set(1);

        assertThatThrownBy(handle::close).isInstanceOf(BackendError.Timeout.class);
        assertThat(backend.sessionsClosed).hasValue(0);
        // The backend may still hold the session, so the handle has not become unusable.
        assertThat(handle.faults()).isNotNull();

        handle.close();
        assertThat(backend.sessionsClosed).hasValue(1);

        handle.close();
        assertThat(backend.sessionsClosed).hasValue(1);
        assertThatThrownBy(handle::faults).isInstanceOf(BackendError.Closed.class);
    }

    @Test
    void concurrentClosesReleaseTheSessionOnce() throws Exception {
        ClusterHandle handle = opened();
        int callers = 8;
        java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(callers);
        try {
            List<java.util.concurrent.Future<?>> closes = new java.util.ArrayList<>();
            for (int i = 0; i < callers; i++) {
                closes.add(pool.submit(() -> {
                    go.await();
                    handle.close();
                    return null;
                }));
            }
            go.countDown();
            for (java.util.concurrent.Future<?> close : closes) {
                close.get(10, java.util.concurrent.TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void whatWasFixedAtOpenStaysReadableEvenWhenTheSessionCannotBeReadOnceClosed() {
        backend.accessorsFailAfterClose = true;
        ClusterHandle handle = opened();
        handle.close();

        assertThat(handle.id().value()).isEqualTo("recording-session");
        assertThat(handle.bootstrapEndpoints().addresses()).containsExactly("localhost:0");
        assertThat(handle.capabilities().supports(CoreCapabilities.FAULT_ARMING)).isTrue();
        assertThat(handle.compatibility()).isEmpty();
    }

    @Test
    void aSessionThatCannotBeReadAsItOpensIsReleasedAndTheOpeningFails() {
        backend.endpointsFailure = new BackendError.TransportFailure("cannot say where it listens", null);

        ClusterOpening opening = opener.open(ClusterRequest.of(plain()));

        assertThat(opening).isInstanceOfSatisfying(ClusterOpening.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("cannot say where it listens"));
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void twoOpeningsAreTwoClusters() {
        backend.sessionCapabilities = BackendCapabilities.none();
        ClusterHandle first = opener.open(ClusterRequest.of(plain())).opened().orElseThrow();
        ClusterHandle second = opener.open(ClusterRequest.of(plain())).opened().orElseThrow();

        first.close();

        assertThat(backend.startCalls).hasValue(2);
        assertThat(backend.sessionsClosed).hasValue(1);
        second.close();
        assertThat(backend.sessionsClosed).hasValue(2);
    }

    private static studio.goodlabs.kafka.kestrel.domain.fault.FaultRule firstRule() {
        return new studio.goodlabs.kafka.kestrel.domain.fault.FaultRule(
                new studio.goodlabs.kafka.kestrel.domain.fault.RuleId("r"),
                studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector.of(
                        studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE,
                        "orders",
                        0,
                        new studio.goodlabs.kafka.kestrel.domain.fault.Occurrence(
                                1, studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope.TOPIC_PARTITION)),
                studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY,
                new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError(
                        studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.REQUEST_TIMED_OUT));
    }
}
