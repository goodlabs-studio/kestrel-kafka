package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import org.junit.jupiter.api.Test;

/**
 * An executed fault records {@code FaultApplied} at the rule phase, caused by the {@code RuleMatched} that triggered it. Required of a backend that advertises {@link ObservationCapabilities#FAULT_APPLIED} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface FaultAppliedEventContract extends ObservationFixture {

    @Test
    default void anAppliedFaultNamesItsRuleItsPhaseAndItsCause() {
        assumeAdvertised(ObservationCapabilities.FAULT_APPLIED);
        assertThat(createBackend().capabilities().supports(CoreCapabilities.OBSERVATION))
                .as("an event type is observable only through a recorder with replay, so observation.events must be advertised too")
                .isTrue();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = rule("rule-1", RuleAction.ReturnError.class);
            ObservationProbe probe = observeRequestFor(session, rule);

            ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("no FaultApplied was delivered"));
            assertThat(applied.ruleId()).isEqualTo(rule.id());
            assertThat(applied.phase()).isEqualTo(rule.phase());
            ScenarioEvent.RuleMatched matched = probe.first(ScenarioEvent.RuleMatched.class)
                    .orElseThrow(() -> new AssertionError("FaultApplied without its RuleMatched"));
            assertThat(applied.causedBy()).contains(matched.eventId());
            assertThat(applied.requestId()).isEqualTo(matched.requestId());
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }
}
