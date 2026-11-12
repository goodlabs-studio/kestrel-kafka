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
 * A matching rule records {@code RuleMatched}, caused by the {@code RequestObserved} of the same request, and delivered after it. Required of a backend that advertises {@link ObservationCapabilities#RULE_MATCHED} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface RuleMatchedEventContract extends ObservationFixture {

    @Test
    default void aMatchedRuleIsCausedByItsRequestAndDeliveredAfterIt() {
        assumeAdvertised(ObservationCapabilities.RULE_MATCHED);
        assertThat(createBackend().capabilities().supports(CoreCapabilities.OBSERVATION))
                .as("an event type is observable only through a recorder with replay, so observation.events must be advertised too")
                .isTrue();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = rule("rule-1", RuleAction.ReturnError.class);
            ObservationProbe probe = observeRequestFor(session, rule);

            ScenarioEvent.RuleMatched matched = probe.awaitFirst(ScenarioEvent.RuleMatched.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("no RuleMatched was delivered"));
            assertThat(matched.ruleId()).isEqualTo(rule.id());
            ScenarioEvent.RequestObserved observed = probe.first(ScenarioEvent.RequestObserved.class)
                    .orElseThrow(() -> new AssertionError("RuleMatched without its RequestObserved"));
            assertThat(matched.causedBy()).contains(observed.eventId());
            assertThat(matched.requestId()).isEqualTo(observed.requestId());
            assertThat(matched.sequence()).isGreaterThan(observed.sequence());
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }
}
