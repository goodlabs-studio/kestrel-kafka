// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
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
 * The D0 invariant (ADR-0004, #205): a scenario states backend-independent requirements, and support is the result of
 * negotiating them against a backend, never a property of the scenario. One immutable definition is unsupported on one
 * backend, runs on another, and runs after the first is upgraded, without being edited; an unsupported scenario is
 * refused before provisioning and is never a failure.
 */
class SupportIsNegotiatedTest {

    private static final CapabilityId NEEDED = new CapabilityId("fault.after-apply-before-response.error.api-0.code-7");

    private static final Scenario SCENARIO = new Scenario(
            "ack-lost",
            new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)),
            Set.of(),
            List.of(new Step.Inject(new FaultRule(
                    new RuleId("ack-lost"),
                    RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                    RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                    new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT)))),
            List.of(),
            Duration.ofSeconds(30));

    private static final class Candidate {
        final RecordingBackend backend = new RecordingBackend();
        final AtomicInteger runs = new AtomicInteger();
        final ScenarioExecutionService service = new ScenarioExecutionService(backend, (scenario, session) -> {
            runs.incrementAndGet();
            return new ScenarioOutcome.Passed(List.of());
        });

        /** A backend that offers everything the scenario needs. */
        Candidate offering() {
            backend.sessionCapabilities = BackendCapabilities.of(new CapabilityId("fault.arming"), NEEDED);
            return this;
        }

        Candidate lacking(Set<CapabilityId> missing) {
            backend.preflightResult = new PreflightResult.Unsupported(missing, "not offered by this backend version");
            return this;
        }
    }

    @Test
    void theSameImmutableScenarioIsUnsupportedOnOneBackendAndRunsOnAnotherAndAfterAnUpgrade() {
        Set<CapabilityId> before = SCENARIO.requiredCapabilities().stream().map(c -> c.id()).collect(java.util.stream.Collectors.toSet());

        Candidate pinned = new Candidate().lacking(Set.of(NEEDED));
        Candidate other = new Candidate().offering();
        Candidate upgraded = new Candidate().offering();

        ScenarioOutcome onPinned = pinned.service.execute(SCENARIO);
        ScenarioOutcome onOther = other.service.execute(SCENARIO);
        ScenarioOutcome onUpgraded = upgraded.service.execute(SCENARIO);

        assertThat(onPinned).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            assertThat(unsupported.missing()).containsExactly(NEEDED);
        });
        assertThat(onOther).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(onUpgraded).isInstanceOf(ScenarioOutcome.Passed.class);

        // What was asked is the scenario's own derivation, identical for every backend, and the definition is untouched.
        assertThat(pinned.backend.lastRequired.stream().map(r -> r.id())).contains(NEEDED);
        assertThat(other.backend.lastRequired).isEqualTo(pinned.backend.lastRequired).isEqualTo(upgraded.backend.lastRequired);
        assertThat(SCENARIO.requiredCapabilities().stream().map(c -> c.id()).collect(java.util.stream.Collectors.toSet()))
                .isEqualTo(before);
    }

    @Test
    void anUnsupportedScenarioIsRefusedBeforeProvisioningAndIsNeverAFailure() {
        Candidate pinned = new Candidate().lacking(Set.of(NEEDED));

        ScenarioOutcome outcome = pinned.service.execute(SCENARIO);

        assertThat(outcome).isNotInstanceOf(ScenarioOutcome.Failed.class).isNotInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(pinned.backend.startCalls).hasValue(0);
        assertThat(pinned.runs).hasValue(0);
    }

    @Test
    void whatPreflightWasToldIsTheFullRequirementNotAWeakenedOne() {
        Candidate pinned = new Candidate().lacking(Set.of(NEEDED));

        pinned.service.execute(SCENARIO);

        // A refusal does not drop the fault: the arming capability and the exact qualified id are both asked.
        assertThat(pinned.backend.lastRequired.stream().map(r -> r.id()))
                .contains(new CapabilityId("fault.arming"), NEEDED);
    }
}
