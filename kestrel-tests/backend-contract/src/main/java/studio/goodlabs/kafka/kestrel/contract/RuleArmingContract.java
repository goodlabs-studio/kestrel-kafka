// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;

/**
 * Every rule-bound event carries the generation of the arming of its rule id (ADR-0015 section 3a), required of a backend
 * that advertises {@link ObservationCapabilities#RULE_ARMING}: a rule that is armed, disarmed and armed again under the
 * same id is a new arming, the second {@code RuleArmed} names a greater generation than the first, and each
 * {@code RuleMatched} carries the generation of the arming that matched it, so a consumer never takes one arming event
 * for the next one.
 */
public interface RuleArmingContract extends ObservationFixture {

    @Test
    default void everyRuleBoundEventCarriesTheGenerationOfTheArmingItBelongsTo() {
        assumeAdvertised(ObservationCapabilities.RULE_ARMING);
        requireObservation();
        requireArming();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = observationFaultRule("rule-1");
            long cursor = session.faults().arm(rule).replayCursor().orElseThrow();
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(cursor));
            traffic.sendRequest(session);
            session.faults().disarm(rule.id());
            session.faults().arm(rule);
            traffic.sendRequest(session);

            List<ScenarioEvent> events = catchUp(probe, traffic.lastRecordedSequence(session));
            List<ScenarioEvent.RuleArmed> armed = events.stream()
                    .filter(e -> e instanceof ScenarioEvent.RuleArmed).map(e -> (ScenarioEvent.RuleArmed) e).toList();
            List<ScenarioEvent.RuleMatched> matched = events.stream()
                    .filter(e -> e instanceof ScenarioEvent.RuleMatched).map(e -> (ScenarioEvent.RuleMatched) e).toList();
            assertThat(armed).as("one RuleArmed per arming").hasSize(2);
            assertThat(matched).as("each arming matched one request").hasSize(2);
            assertThat(armed).allSatisfy(a -> assertThat(a.arming()).as("a RuleArmed states its generation").isPresent());
            assertThat(armed.get(1).arming().getAsLong()).as("a later arming has a greater generation")
                    .isGreaterThan(armed.get(0).arming().getAsLong());
            assertThat(matched.get(0).arming()).as("a match carries the generation of the arming that matched it")
                    .isEqualTo(armed.get(0).arming());
            assertThat(matched.get(1).arming()).isEqualTo(armed.get(1).arming());
        }
    }
}
