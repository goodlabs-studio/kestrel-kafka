// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicAutoCreation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;

/** The gate used directly, as the cluster opener will use it: no scenario is involved. */
class ClusterGateTest {

    private final RecordingBackend backend = new RecordingBackend();
    private final ClusterGate gate = new ClusterGate();

    private static ClusterSpecification autoCreating() {
        return new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7))
                .withAutoCreation(TopicAutoCreation.enabled(1));
    }

    private ClusterGate.Opening open(ClusterSpecification cluster, Set<CapabilityRequirement> required) {
        return gate.open(backend, cluster, required, session -> Optional.empty());
    }

    @Test
    void aCallerThatRequiresNothingStillNegotiatesWhatTheSpecificationDerives() {
        open(autoCreating(), Set.of());

        assertThat(backend.lastRequired.stream().map(CapabilityRequirement::id).collect(Collectors.toSet()))
                .containsExactly(CoreCapabilities.TOPIC_AUTO_CREATE);
    }

    @Test
    void whatTheCallerRequiresIsAskedAlongsideWhatTheSpecificationDerives() {
        CapabilityId extra = new CapabilityId("produce.after-apply-disconnect");

        open(autoCreating(), Set.of(new CapabilityRequirement(extra)));

        assertThat(backend.lastRequired.stream().map(CapabilityRequirement::id).collect(Collectors.toSet()))
                .containsExactlyInAnyOrder(extra, CoreCapabilities.TOPIC_AUTO_CREATE);
    }

    @Test
    void aSessionWithoutADerivedCapabilityIsUnsupportedAtRuntimeAndClosed() {
        backend.sessionCapabilities = BackendCapabilities.none();

        ClusterGate.Opening opening = open(autoCreating(), Set.of());

        assertThat(opening).isInstanceOfSatisfying(ClusterGate.Opening.Stopped.class, stopped ->
                assertThat(stopped.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
                    assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.RUNTIME);
                    assertThat(unsupported.missing()).containsExactly(CoreCapabilities.TOPIC_AUTO_CREATE);
                }));
        assertThat(backend.sessionsClosed).hasValue(1);
    }

    @Test
    void aRefusedPreflightStartsNothing() {
        backend.preflightResult =
                new PreflightResult.Unsupported(Set.of(CoreCapabilities.TOPIC_AUTO_CREATE), "not offered");

        ClusterGate.Opening opening = open(autoCreating(), Set.of());

        assertThat(opening).isInstanceOf(ClusterGate.Opening.Stopped.class);
        assertThat(backend.startCalls).hasValue(0);
    }

    @Test
    void aReadyOpeningHandsTheOpenSessionToTheCaller() {
        backend.sessionCapabilities = BackendCapabilities.of(CoreCapabilities.TOPIC_AUTO_CREATE);

        ClusterGate.Opening opening = open(autoCreating(), Set.of());

        assertThat(opening).isInstanceOf(ClusterGate.Opening.Ready.class);
        assertThat(backend.sessionsClosed).hasValue(0);
    }

    @Test
    void anAfterStartOutcomeEndsTheAttemptAndClosesTheSession() {
        backend.sessionCapabilities = BackendCapabilities.of(CoreCapabilities.TOPIC_AUTO_CREATE);
        ScenarioOutcome broken = new ScenarioOutcome.InfrastructureError("the session deviates");

        ClusterGate.Opening opening =
                gate.open(backend, autoCreating(), Set.of(), session -> Optional.of(broken));

        assertThat(opening).isEqualTo(new ClusterGate.Opening.Stopped(broken));
        assertThat(backend.sessionsClosed).hasValue(1);
    }
}
