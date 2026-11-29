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
 * Arming a rule records a {@code RuleArmed} event before {@code arm} returns, and it has no cause. Required of a backend that advertises {@link ObservationCapabilities#RULE_ARMED} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface RuleArmedEventContract extends ObservationFixture {

    @Test
    default void armingRecordsARuleArmedEventWithNoCause() {
        assumeAdvertised(ObservationCapabilities.RULE_ARMED);
        requireObservation();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = observationFaultRule("rule-1");
            long cursor = session.faults().arm(rule).replayCursor().orElseThrow();

            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(cursor));

            ScenarioEvent.RuleArmed armed = probe.awaitFirst(ScenarioEvent.RuleArmed.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("no RuleArmed was delivered"));
            assertThat(armed.ruleId()).isEqualTo(rule.id());
            assertThat(armed.causedBy()).isEmpty();
            assertThat(armed.sequence()).isEqualTo(cursor);
        }
    }
}
