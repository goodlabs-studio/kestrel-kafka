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
 * A response the backend wrote is recorded as {@code ResponseWritten} for its request, caused by that request or by the fault that produced it. The error it carried is optional: a backend that writes a response without decoding it may leave it empty, and one that reports it must report it correctly. A backend with no view of what it wrote must not advertise this. Required of a backend that advertises {@link ObservationCapabilities#RESPONSE_WRITTEN} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface ResponseWrittenEventContract extends ObservationFixture {

    @Test
    default void anOrdinaryResponseIsRecordedForItsRequestAfterItsCause() {
        assumeAdvertised(ObservationCapabilities.RESPONSE_WRITTEN);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendRequest(session);

            probe.awaitFirst(ScenarioEvent.ResponseWritten.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("no ResponseWritten was delivered"));
            ObservationAsserts.assertCausalityOfWindow(session, probe.events());
        }
    }

    @Test
    default void anErrorThatTheResponseReportsIsTheOneTheFaultReturned() {
        assumeAdvertised(ObservationCapabilities.RESPONSE_WRITTEN);
        assumeAdvertised(CoreCapabilities.FAULT_ARMING);
        requireObservation();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = observationFaultRule("rule-1");
            Assumptions.assumeTrue(
                    rule.action() instanceof studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError,
                    "the fixture's rule does not return an error");
            ObservationProbe probe = observeRequestFor(session, rule);

            // The client's own earlier requests (versions, metadata) are answered too: look for the
            // response of the request the fault hit.
            ScenarioEvent.FaultApplied applied =
                    probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                            .orElseThrow(() -> new AssertionError("no FaultApplied was delivered"));
            ScenarioEvent.ResponseWritten written =
                    probe.awaitFirst(
                                    ScenarioEvent.ResponseWritten.class,
                                    w -> w.requestId().equals(applied.requestId()),
                                    observationTimeout())
                            .orElseThrow(() -> new AssertionError("no ResponseWritten for the faulted request was delivered"));
            var action = (studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError) rule.action();
            assertThat(written.error()).as("the error is optional, but one that is reported must be right")
                    .satisfiesAnyOf(
                            e -> assertThat(e).isEmpty(),
                            e -> assertThat(e).contains(action.error()));
            ObservationAsserts.assertCausalityOfWindow(session, probe.events());
        }
    }
}
