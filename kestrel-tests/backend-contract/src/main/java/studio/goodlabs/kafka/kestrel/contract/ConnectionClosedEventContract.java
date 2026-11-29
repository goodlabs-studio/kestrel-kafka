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
 * A connection the backend saw closed is recorded as {@code ConnectionClosed}. One closed by a fault names the {@code FaultApplied} that closed it. A backend with no view of the connection layer must not advertise this. Required of a backend that advertises {@link ObservationCapabilities#CONNECTION_CLOSED} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface ConnectionClosedEventContract extends ObservationFixture {

    @Test
    default void aConnectionTheClientClosedIsRecordedWithoutAFault() {
        assumeAdvertised(ObservationCapabilities.CONNECTION_CLOSED);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.closeConnection(session);

            probe.awaitFirst(ScenarioEvent.ConnectionClosed.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("no ConnectionClosed was delivered"));
            ObservationAsserts.assertCausalityOfWindow(session, probe.events());
        }
    }

    @Test
    default void aConnectionClosedByAFaultNamesTheFaultThatClosedIt() {
        assumeAdvertised(ObservationCapabilities.CONNECTION_CLOSED);
        assumeAdvertised(ObservationCapabilities.FAULT_APPLIED);
        assumeAdvertised(CoreCapabilities.FAULT_ARMING);
        requireObservation();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultRule rule = observationDisconnectRule("rule-1");
            ObservationProbe probe;
            try {
                probe = observeRequestFor(session, rule);
            } catch (studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing e) {
                Assumptions.abort("the backend does not support the disconnect rule: " + e.getMessage());
                return;
            }

            ScenarioEvent.ConnectionClosed closed =
                    probe.awaitFirst(
                                    ScenarioEvent.ConnectionClosed.class,
                                    c -> c.reason() == studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.FAULT,
                                    observationTimeout())
                            .orElseThrow(() -> new AssertionError("no ConnectionClosed by a fault was delivered"));
            assertThat(closed.reason()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.FAULT);
            assertThat(closed.causedBy()).as("a fault-induced close names the fault").isPresent();
            ObservationAsserts.assertCausalityOfWindow(session, probe.events());
        }
    }
}
