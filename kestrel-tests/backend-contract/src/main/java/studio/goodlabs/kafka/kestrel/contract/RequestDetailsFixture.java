// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.DetailRequest;
import studio.goodlabs.kafka.kestrel.domain.event.RequestDetails;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * What the request-detail contracts (ADR-0006, amendment of #56) share: requests written by hand, one after another, each
 * observed exactly once, and what the backend reported for each in the order they were written.
 *
 * <p>The independent evidence is the request itself: {@link DetailRequest#carries()} is what the bytes of that request hold,
 * and the bytes are written with the Apache Kafka client's own message classes, not by the backend under test. A backend is
 * not asked to read more than the wire says, and it is not allowed to read less.
 */
public interface RequestDetailsFixture extends ObservationFixture {

    /** The requests the backend observed for {@code requests}, in the order they were written, exactly one for each. */
    default List<ScenarioEvent.RequestObserved> observedFor(DetailRequest... requests) {
        requireObservation();
        ObservationTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            for (DetailRequest request : requests) {
                traffic.sendByHand(session, request);
            }
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            List<Integer> asked = Arrays.stream(requests).map(DetailRequest::api).toList();
            List<ScenarioEvent.RequestObserved> observed = probe.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> asked.contains((int) r.api().value()))
                    .toList();
            assertThat(observed)
                    .as("exactly one request was observed for each request written, in the order written: %s", Arrays.toString(requests))
                    .hasSize(requests.length);
            List<ScenarioEvent.RequestObserved> inOrder = new ArrayList<>(observed);
            for (int i = 0; i < requests.length; i++) {
                assertThat((int) inOrder.get(i).api().value()).as("the api of %s", requests[i]).isEqualTo(requests[i].api());
                assertThat((int) inOrder.get(i).version()).as("the version of %s", requests[i]).isEqualTo(requests[i].version());
            }
            return inOrder;
        }
    }

    /** The details reported for the one request {@code request}. */
    default RequestDetails detailsOf(DetailRequest request) {
        return observedFor(request).get(0).details();
    }
}
