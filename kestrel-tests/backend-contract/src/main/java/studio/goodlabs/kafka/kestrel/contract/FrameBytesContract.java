// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.util.List;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

/**
 * The size of the frames, read from the wire (ADR-0006). Required of a backend that advertises
 * {@link ObservationCapabilities#REQUEST_BYTES} or {@link ObservationCapabilities#RESPONSE_BYTES};
 * each test applies only to the one it advertises.
 *
 * <p>The size is that of the frame without its 4-byte length prefix. The independent evidence is the
 * client: it sends two Produce requests that differ only in the size of the value, so the request
 * frames must differ by exactly that much (a few bytes of slack allow for the varint encoding of
 * the length), neither can be smaller than the payload it carried, and a response of the same shape
 * has the same size. A backend that reports a constant, zero, or a size it computed from something
 * other than the frame fails here.
 */
public interface FrameBytesContract extends ObservationFixture {

    int SMALL = 100;
    int LARGE = 1_100;

    @Test
    default void aRequestFrameGrowsByExactlyThePayloadItCarries() {
        assumeAdvertised(ObservationCapabilities.REQUEST_BYTES);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendRequestWithPayload(session, SMALL);
            traffic.sendRequestWithPayload(session, LARGE);

            List<ScenarioEvent.RequestObserved> produces = twoProduces(session, probe, traffic);
            OptionalInt small = produces.get(0).requestBytes();
            OptionalInt large = produces.get(1).requestBytes();
            assertThat(small).as("a Produce reports the size of its frame").isPresent();
            assertThat(large).isPresent();
            assertThat(small.getAsInt()).as("the frame holds at least the payload it carried").isGreaterThan(SMALL);
            assertThat(large.getAsInt() - small.getAsInt())
                    .as("the frames differ by the payload that differs")
                    .isBetween(LARGE - SMALL, LARGE - SMALL + 8);
        }
    }

    @Test
    default void aResponseFrameIsReportedAndRequestsOfTheSameShapeGetTheSameSize() {
        assumeAdvertised(ObservationCapabilities.RESPONSE_BYTES);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendRequestWithPayload(session, SMALL);
            traffic.sendRequestWithPayload(session, LARGE);

            List<ScenarioEvent.RequestObserved> produces = twoProduces(session, probe, traffic);
            // A response is recorded after its write returns, so it can trail the client's receipt of it.
            assertThat(probe.awaitMatching(
                            seen -> produces.stream().allMatch(r -> seen.stream().anyMatch(e ->
                                    e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(r.requestId()))),
                            observationTimeout()))
                    .as("both Produce requests were answered")
                    .isTrue();
            List<ScenarioEvent> events = probe.events();
            List<ScenarioEvent.ResponseWritten> responses = produces.stream()
                    .map(r -> responseTo(events, r.requestId()))
                    .toList();
            assertThat(responses.get(0).bytes()).as("a response reports the size of its frame").isPresent();
            assertThat(responses.get(0).bytes().getAsInt()).as("a response frame is never empty").isPositive();
            assertThat(responses.get(1).bytes())
                    .as("the response to a Produce of the same shape has the same size, whatever the request carried")
                    .isEqualTo(responses.get(0).bytes());
        }
    }

    private List<ScenarioEvent.RequestObserved> twoProduces(
            ClusterSession session, ObservationProbe probe, ObservationTraffic traffic) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
        List<ScenarioEvent.RequestObserved> produces = probe.events().stream()
                .filter(ScenarioEvent.RequestObserved.class::isInstance)
                .map(ScenarioEvent.RequestObserved.class::cast)
                .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                .toList();
        assertThat(produces).as("the two Produce requests of the stimulus").hasSizeGreaterThanOrEqualTo(2);
        return produces.subList(produces.size() - 2, produces.size());
    }

    private static ScenarioEvent.ResponseWritten responseTo(List<ScenarioEvent> events, RequestId request) {
        return events.stream()
                .filter(ScenarioEvent.ResponseWritten.class::isInstance)
                .map(ScenarioEvent.ResponseWritten.class::cast)
                .filter(w -> w.requestId().equals(request))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no response was written for " + request));
    }
}
