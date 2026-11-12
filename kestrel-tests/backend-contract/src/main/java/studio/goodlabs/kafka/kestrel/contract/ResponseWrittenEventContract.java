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
 * A response the backend wrote is recorded as {@code ResponseWritten}, after what caused it, carrying the error it returned. A backend with no view of what it wrote must not advertise this. Required of a backend that advertises {@link ObservationCapabilities#RESPONSE_WRITTEN} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface ResponseWrittenEventContract extends ObservationFixture {

    @Test
    default void aWrittenResponseIsRecordedAfterItsCauseWithTheErrorItCarried() {
        assumeAdvertised(ObservationCapabilities.RESPONSE_WRITTEN);
        assertThat(createBackend().capabilities().supports(CoreCapabilities.OBSERVATION))
                .as("an event type is observable only through a recorder with replay, so observation.events must be advertised too")
                .isTrue();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = rule("rule-1", RuleAction.ReturnError.class);
            ObservationProbe probe = observeRequestFor(session, rule);

            ScenarioEvent.ResponseWritten written =
                    probe.awaitFirst(ScenarioEvent.ResponseWritten.class, observationTimeout())
                            .orElseThrow(() -> new AssertionError("no ResponseWritten was delivered"));
            RuleAction.ReturnError action = (RuleAction.ReturnError) rule.action();
            assertThat(written.error()).contains(action.error());
            assertThat(written.sequence())
                    .isGreaterThan(probe.first(ScenarioEvent.RequestObserved.class).orElseThrow().sequence());
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }
}
