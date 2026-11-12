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
 * A connection the backend closed is recorded as {@code ConnectionClosed}, after the request that caused it. A backend with no view of the connection layer must not advertise this. Required of a backend that advertises {@link ObservationCapabilities#CONNECTION_CLOSED} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface ConnectionClosedEventContract extends ObservationFixture {

    @Test
    default void aClosedConnectionIsRecordedAfterTheRequestThatCausedIt() {
        assumeAdvertised(ObservationCapabilities.CONNECTION_CLOSED);
        assertThat(createBackend().capabilities().supports(CoreCapabilities.OBSERVATION))
                .as("an event type is observable only through a recorder with replay, so observation.events must be advertised too")
                .isTrue();
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = rule("rule-1", RuleAction.DisconnectConnection.class);
            ObservationProbe probe = observeRequestFor(session, rule);

            ScenarioEvent.ConnectionClosed closed =
                    probe.awaitFirst(ScenarioEvent.ConnectionClosed.class, observationTimeout())
                            .orElseThrow(() -> new AssertionError("no ConnectionClosed was delivered"));
            ScenarioEvent.RequestObserved observed = probe.first(ScenarioEvent.RequestObserved.class)
                    .orElseThrow(() -> new AssertionError("ConnectionClosed without its RequestObserved"));
            assertThat(closed.requestId()).as("a close caused by a request names it").contains(observed.requestId());
            assertThat(closed.sequence()).isGreaterThan(observed.sequence());
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }
}
