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
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement.ApiVersions;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Exact-wire version legality is a preflight question (#525, S20; algebra F6, fixture 6). The protocol versions a typed plan exchanges
 * are requirements on the target: judged against what the target states (the registry, then the backend's promise) before anything is
 * provisioned, and against the started session's effective profile when the target stated nothing earlier. A version the target does
 * not support ends the run, and it is never replaced by another version.
 */
class ExactWireVersionNegotiationTest {
    private static final ApiVersions PRODUCE_10 = new ApiVersions(KnownKafkaIds.PRODUCE, ApiVersionRange.exactly(10));
    private static final ApiVersions PRODUCE_7 = new ApiVersions(KnownKafkaIds.PRODUCE, ApiVersionRange.exactly(7));
    private static final KafkaRelease RELEASE = new KafkaRelease(3, 7);

    private final RecordingBackend backend = new RecordingBackend();
    private final AtomicInteger runnerCalls = new AtomicInteger();
    private final ScenarioRunner runner = (scenario, session) -> {
        runnerCalls.incrementAndGet();
        return new ScenarioOutcome.Passed(List.of());
    };

    private ScenarioExecutionService service(CompatibilityRegistry registry) {
        return new ScenarioExecutionService(backend, runner, registry);
    }

    private static Scenario exchanging(ApiVersions... versions) {
        return new Scenario("wire", new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)),
                Set.of(), List.of(), List.of(), Duration.ofSeconds(30)).withExactWire(List.of(versions));
    }

    private static ClusterCompatibility presenting(int min, int max) {
        return ClusterCompatibility.uniform(1, new CompatibilityProfile(RELEASE, Map.of(KnownKafkaIds.PRODUCE, ApiVersionRange.of(min, max)), Map.of()));
    }

    private static ClusterCompatibility presentingRelease() {
        return ClusterCompatibility.uniform(1, CompatibilityProfile.ofRelease(RELEASE));
    }

    @Test void aVersionTheBackendsPromiseLacksIsInapplicableAndNothingIsProvisioned() {
        backend.compatibilityResolution = new CompatibilityResolution.Presents(presenting(0, 9));

        var outcome = service(CompatibilityRegistry.knowingNothing()).execute(exchanging(PRODUCE_10));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Inapplicable.class, inapplicable ->
                assertThat(inapplicable.detail()).contains("Produce").contains("10").contains("0..9"));
        assertThat(backend.startCalls).hasValue(0);
        assertThat(backend.preflightCalls).hasValue(0);
        assertThat(runnerCalls).hasValue(0);
    }

    @Test void aVersionTheBackendsPromiseSupportsRunsAtThatVersion() {
        backend.compatibilityResolution = new CompatibilityResolution.Presents(presenting(0, 10));

        var outcome = service(CompatibilityRegistry.knowingNothing()).execute(exchanging(PRODUCE_10));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(backend.startCalls).hasValue(1);
    }

    @Test void everyVersionOfTheSameApiThePlanExchangesIsJudgedOnItsOwn() {
        backend.compatibilityResolution = new CompatibilityResolution.Presents(presenting(0, 9));

        // 7 is supported and 10 is not: the one that is supported does not stand in for the one that is not
        var outcome = service(CompatibilityRegistry.knowingNothing()).execute(exchanging(PRODUCE_7, PRODUCE_10));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Inapplicable.class, inapplicable ->
                assertThat(inapplicable.evidence()).hasSize(1));
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test void aRegistryThatStatesTheRangeSettlesItBeforeTheBackendIsAsked() {
        CompatibilityRegistry registry = target -> new CompatibilityProfile(target.release(), Map.of(KnownKafkaIds.PRODUCE, ApiVersionRange.of(0, 8)), Map.of());

        var outcome = service(registry).execute(exchanging(PRODUCE_10));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Inapplicable.class);
        assertThat(backend.resolveCalls).hasValue(0);
    }

    @Test void aTargetThatStatesNoRangeBeforeItStartsIsNotRefusedOnAGuessAndIsCheckedWhenTheSessionStarts() {
        // the backend presents the release only (as a real broker does before it runs), so the version is neither supported nor refused yet
        backend.compatibilityResolution = new CompatibilityResolution.Presents(presentingRelease());
        backend.effectiveCompatibility = Optional.of(presenting(0, 9));

        var outcome = service(CompatibilityRegistry.knowingNothing()).execute(exchanging(PRODUCE_10));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.RUNTIME);
            assertThat(unsupported.detail()).contains("Produce").contains("10");
        });
        assertThat(runnerCalls).hasValue(0);
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test void aSessionThatSupportsTheVersionRunsIt() {
        backend.compatibilityResolution = new CompatibilityResolution.Presents(presentingRelease());
        backend.effectiveCompatibility = Optional.of(presenting(0, 11));

        assertThat(service(CompatibilityRegistry.knowingNothing()).execute(exchanging(PRODUCE_10))).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(runnerCalls).hasValue(1);
    }

    @Test void aBackendThatCannotPresentTheTargetDoesNotRefuseAPlanOnTheVersionAlone() {
        // the default backend reports no compatibility; the plan's versions are not an authored requirement, so it is not refused for that
        backend.effectiveCompatibility = Optional.of(presenting(0, 10));

        assertThat(service(CompatibilityRegistry.knowingNothing()).execute(exchanging(PRODUCE_10))).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test void aSessionThatStatesNoProfileCannotRefuseTheVersion() {
        assertThat(service(CompatibilityRegistry.knowingNothing()).execute(exchanging(PRODUCE_10))).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test void aPlanThatExchangesNothingNeverConsultsCompatibility() {
        var outcome = service(CompatibilityRegistry.knowingNothing()).execute(exchanging());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(backend.resolveCalls).hasValue(0);
    }

    @Test void anApiTheTargetDoesNotStateIsNotRefused() {
        var fetch = new ApiVersions(KafkaApiKey.of(1), ApiVersionRange.exactly(12));
        backend.compatibilityResolution = new CompatibilityResolution.Presents(presenting(0, 9));

        assertThat(service(CompatibilityRegistry.knowingNothing()).execute(exchanging(fetch))).isInstanceOf(ScenarioOutcome.Passed.class);
    }
}
