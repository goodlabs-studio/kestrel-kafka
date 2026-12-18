// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureStatus;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KnownCompatibilityIds;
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
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * Target admission is the one static question a run's target is asked before anything is provisioned (ADR-0007, ADR-0014): the
 * backend's compatibility promise, then its capability preflight. A run asks it, and so does a preflight at target depth, so the two
 * can never answer differently; this test pins what it decides and that it never starts anything.
 */
class TargetAdmissionTest {

    private static final CapabilityId NEEDED = new CapabilityId("fault.after-apply-before-response.error.api-0.code-7");

    private static final Scenario SCENARIO = new Scenario("ack-lost",
            new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)), Set.of(),
            List.of(new Step.Inject(new FaultRule(new RuleId("ack-lost"),
                    RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                    RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT)))),
            List.of(), Duration.ofSeconds(30));

    private final RecordingBackend backend = new RecordingBackend();

    private TargetAdmission.Result ask() {
        return TargetAdmission.check(backend, CompatibilityRegistry.knowingNothing(), SCENARIO);
    }

    @Test
    void aBackendThatCanRunTheScenarioIsEstablishedAndNothingIsProvisioned() {
        var result = ask();
        assertThat(result.refusal()).isEmpty();
        assertThat(result.undeterminable()).isEmpty();
        assertThat(backend.preflightCalls.get()).isEqualTo(1);
        assertThat(backend.startCalls.get()).as("a static question never provisions a cluster").isZero();
        assertThat(backend.lastRequired).as("it asks for what the scenario requires, derived").isNotEmpty();
    }

    @Test
    void aMissingCapabilityIsRefusedAtPreflightNamingItAndNothingIsStarted() {
        backend.preflightResult = new PreflightResult.Unsupported(Set.of(NEEDED), "not offered by this backend version");
        var refusal = ask().refusal().orElseThrow();
        assertThat(refusal).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            assertThat(unsupported.missing()).containsExactly(NEEDED);
        });
        assertThat(backend.startCalls.get()).isZero();
    }

    @Test
    void aTargetTheKafkaReleaseCannotSatisfyIsInapplicableAndTheBackendIsNeverAsked() {
        var requirement = CompatibilityRequirement.Feature.enabled(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL);
        var scenario = new Scenario("rebalance", SCENARIO.cluster(), Set.of(), List.of(), List.of(), Duration.ofSeconds(30),
                new ScenarioCompatibility(CompatibilityRequirements.of(requirement), ClientProfile.undeclared()));
        CompatibilityRegistry absent = target -> new CompatibilityProfile(target.release(), Map.of(),
                Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, FeatureStatus.absent("shipped in 3.7")));
        var result = TargetAdmission.check(backend, absent, scenario);
        assertThat(result.refusal().orElseThrow()).isInstanceOf(ScenarioOutcome.Inapplicable.class);
        assertThat(backend.resolveCalls).hasValue(0);
        assertThat(backend.preflightCalls).hasValue(0);
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void aBackendThatDoesNotReportWhichKafkaItPresentsIsUnsupportedForAScenarioWithCompatibilityRequirements() {
        var requirement = CompatibilityRequirement.Feature.enabled(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL);
        var scenario = new Scenario("rebalance", SCENARIO.cluster(), Set.of(), List.of(), List.of(), Duration.ofSeconds(30),
                new ScenarioCompatibility(CompatibilityRequirements.of(requirement), ClientProfile.undeclared()));
        CompatibilityRegistry unknown = target -> CompatibilityProfile.ofRelease(target.release());
        var result = TargetAdmission.check(backend, unknown, scenario);
        assertThat(result.refusal().orElseThrow()).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class,
                unsupported -> assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));
        assertThat(backend.preflightCalls).hasValue(0);
    }

    @Test
    void aBackendThatCannotBeAskedMakesTheTargetUndeterminableNeverARefusal() {
        backend.preflightFailure = new BackendError.TransportFailure("the sidecar did not answer", null);
        var result = ask();
        assertThat(result.refusal()).as("an unreachable backend is not a refusal of the plan").isEmpty();
        assertThat(result.undeterminable()).hasValueSatisfying(detail -> assertThat(detail).contains("did not answer"));
        assertThat(backend.startCalls.get()).isZero();
    }

    @Test
    void aCapabilityMissingErrorRaisedWhileAskingIsAnUnsupportedPreflightRefusal() {
        backend.preflightFailure = new BackendError.CapabilityMissing(Set.of(NEEDED), "the sidecar lacks it");
        assertThat(ask().refusal().orElseThrow()).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class,
                unsupported -> assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));
    }
}
