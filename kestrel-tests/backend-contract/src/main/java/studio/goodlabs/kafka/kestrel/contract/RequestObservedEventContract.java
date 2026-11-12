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
 * A request that reaches the backend is recorded as {@code RequestObserved}, with no cause, after the rule that will match it was armed. Required of a backend that advertises {@link ObservationCapabilities#REQUEST_OBSERVED} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface RequestObservedEventContract extends ObservationFixture {

    @Test
    default void aRequestIsRecordedAsObservedAfterTheRuleWasArmed() {
        assumeAdvertised(ObservationCapabilities.REQUEST_OBSERVED);
        assertThat(createBackend().capabilities().supports(CoreCapabilities.OBSERVATION))
                .as("an event type is observable only through a recorder with replay, so observation.events must be advertised too")
                .isTrue();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = rule("rule-1", RuleAction.ReturnError.class);
            ObservationProbe probe = observeRequestFor(session, rule);

            ScenarioEvent.RequestObserved observed =
                    probe.awaitFirst(ScenarioEvent.RequestObserved.class, observationTimeout())
                            .orElseThrow(() -> new AssertionError("no RequestObserved was delivered"));
            assertThat(observed.api()).isEqualTo(rule.selector().api());
            assertThat(observed.causedBy()).isEmpty();
            ScenarioEvent.RuleArmed armed = probe.first(ScenarioEvent.RuleArmed.class).orElseThrow();
            assertThat(observed.sequence()).isGreaterThan(armed.sequence());
        }
    }
}
