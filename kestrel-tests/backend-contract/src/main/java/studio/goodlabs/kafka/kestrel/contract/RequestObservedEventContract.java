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
 * An ordinary request that reaches the backend is recorded as {@code RequestObserved}, with no cause. It needs no fault rule. Required of a backend that advertises {@link ObservationCapabilities#REQUEST_OBSERVED} (and, with it,
 * {@link CoreCapabilities#OBSERVATION}); skipped only when it is not advertised.
 */
public interface RequestObservedEventContract extends ObservationFixture {

    @Test
    default void anOrdinaryRequestIsRecordedAsObservedWithNoCause() {
        assumeAdvertised(ObservationCapabilities.REQUEST_OBSERVED);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendRequest(session);

            ScenarioEvent.RequestObserved observed = probe.awaitFirst(
                            ScenarioEvent.RequestObserved.class, r -> r.api().equals(KnownKafkaIds.PRODUCE), observationTimeout())
                    .orElseThrow(() -> new AssertionError("no RequestObserved of the Produce was delivered"));
            assertThat(observed.api()).isEqualTo(KnownKafkaIds.PRODUCE);
            assertThat(observed.causedBy()).isEmpty();
        }
    }
}
