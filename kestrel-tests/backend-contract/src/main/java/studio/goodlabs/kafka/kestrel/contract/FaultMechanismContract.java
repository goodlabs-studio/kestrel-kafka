// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * The typed fields of a {@code FaultApplied} (ADR-0006 section 5): what the executing code actually did, and, for a response
 * injection only, who produced the error. Required of a backend that advertises
 * {@link ObservationCapabilities#FAULT_MECHANISM} or {@link ObservationCapabilities#FAULT_ERROR_ORIGIN}.
 *
 * <p>The independent evidence is the traffic itself: the contract's disconnect rule closes the connection, so the mechanism the
 * event reports must be transport interference and an error origin has nothing to describe; a backend that stamps one value on
 * every event, derives it from the action name, or reports an origin for a fault that fabricated no answer fails here. Origin
 * is exercised only by backends that advertise it, on the rule the backend supports for answers.
 */
public interface FaultMechanismContract extends ObservationFixture {

    @Test
    default void aDisconnectIsTransportInterferenceAndNeverCarriesAnErrorOrigin() {
        assumeAdvertised(ObservationCapabilities.FAULT_MECHANISM);
        requireObservation();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = observeRequestFor(session, observationDisconnectRule("closes"));

            ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("no FaultApplied was delivered"));
            assertThat(applied.mechanism()).as("what the code did, as the closing of a connection")
                    .isEqualTo(Optional.of(ScenarioEvent.FaultApplied.Mechanism.TRANSPORT_INTERFERENCE));
            assertThat(applied.errorOrigin()).as("an origin describes an injected error answer, and none was injected").isEmpty();
        }
    }

    @Test
    default void anAnswerTheRuleFabricatesIsAResponseInjectionWithASyntheticOriginWhenTheBackendReportsOrigin() {
        assumeAdvertised(ObservationCapabilities.FAULT_ERROR_ORIGIN);
        requireObservation();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = observeRequestFor(session, observationFaultRule("fabricates"));

            ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("no FaultApplied was delivered"));
            if (applied.mechanism().equals(Optional.of(ScenarioEvent.FaultApplied.Mechanism.RESPONSE_INJECTION))) {
                assertThat(applied.errorOrigin()).as("a rule-fabricated error answer is synthetic, not a broker's")
                        .isEqualTo(Optional.of(ScenarioEvent.FaultApplied.ErrorOrigin.SYNTHETIC));
            } else {
                assertThat(applied.errorOrigin()).as("no response injection was reported, so no origin may be").isEmpty();
            }
        }
    }
}
