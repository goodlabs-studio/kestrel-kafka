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
 * A matching rule records {@code RuleMatched}, caused by the {@code RequestObserved} of the same request. When several rules match one request each records its own match. Required of a backend that advertises {@link ObservationCapabilities#RULE_MATCHED} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface RuleMatchedEventContract extends ObservationFixture {

    @Test
    default void aMatchedRuleIsCausedByItsRequestAndDeliveredAfterIt() {
        assumeAdvertised(ObservationCapabilities.RULE_MATCHED);
        requireObservation();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = observationFaultRule("rule-1");
            ObservationProbe probe = observeRequestFor(session, rule);

            ScenarioEvent.RuleMatched matched = probe.awaitFirst(ScenarioEvent.RuleMatched.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("no RuleMatched was delivered"));
            assertThat(matched.ruleId()).isEqualTo(rule.id());
            ObservationAsserts.assertCausalityOfWindow(session, probe.events());
        }
    }

    @Test
    default void whenSeveralRulesMatchOneRequestEachRecordsItsOwnMatch() {
        assumeAdvertised(ObservationCapabilities.RULE_MATCHED);
        requireObservation();
        requireArming();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule first = observationFaultRule("rule-a");
            FaultRule second = observationFaultRule("rule-b");
            long cursor = session.faults().arm(first).replayCursor().orElseThrow();
            session.faults().arm(second);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(cursor));
            // The subscription must be established and current before any traffic: the request below records more
            // events than a small retention holds, so a replay that is still being delivered while it is produced can
            // have its first events evicted (observed as an intermittent failure under load). Waiting for the two
            // RuleArmed events does not enlarge the retention, which the eviction contracts rely on.
            catchUp(probe, traffic.lastRecordedSequence(session));

            traffic.sendRequest(session);

            List<ScenarioEvent> events = catchUp(probe, traffic.lastRecordedSequence(session));
            List<ScenarioEvent.RuleMatched> matches = events.stream()
                    .filter(e -> e instanceof ScenarioEvent.RuleMatched)
                    .map(e -> (ScenarioEvent.RuleMatched) e)
                    .toList();
            assertThat(matches).extracting(ScenarioEvent.RuleMatched::ruleId).containsExactlyInAnyOrder(first.id(), second.id());
            assertThat(matches).extracting(ScenarioEvent.RuleMatched::requestId).containsOnly(matches.get(0).requestId());
            ObservationAsserts.assertCausalityOfWindow(session, events);
        }
    }
}
