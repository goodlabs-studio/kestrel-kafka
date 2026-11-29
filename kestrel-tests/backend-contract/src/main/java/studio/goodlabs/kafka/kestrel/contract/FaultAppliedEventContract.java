// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * An executed fault records {@code FaultApplied} at the rule phase, caused by the {@code RuleMatched} of that rule on that request. Required of a backend that advertises {@link ObservationCapabilities#FAULT_APPLIED} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface FaultAppliedEventContract extends ObservationFixture {

    @Test
    default void anAppliedFaultNamesItsRuleItsPhaseAndItsCause() {
        assumeAdvertised(ObservationCapabilities.FAULT_APPLIED);
        requireObservation();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = observationFaultRule("rule-1");
            ObservationProbe probe = observeRequestFor(session, rule);

            ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("no FaultApplied was delivered"));
            assertThat(applied.ruleId()).isEqualTo(rule.id());
            assertThat(applied.phase()).isEqualTo(rule.phase());
            ObservationAsserts.assertCausalityOfWindow(session, probe.events());
        }
    }
}
