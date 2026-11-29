// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * The acknowledgment mode of a Produce, read from the request the backend received (ADR-0006). Required of a backend that
 * advertises {@link ObservationCapabilities#PRODUCE_ACKS}.
 *
 * <p>The independent evidence is the client: it sends Produce requests with {@code acks} of -1, 0 and 1, so each
 * {@code RequestObserved} must carry exactly the value that client configured and no other, in particular {@code 0} is a
 * value (not "absent") and -1 is not turned into 1. Only a Produce carries one. A backend that does not advertise the
 * capability must not report it at all: absent means "not observed", never a default.
 */
public interface ProduceAcksContract extends ObservationFixture {

    @Test
    default void aProduceReportsTheAcknowledgmentModeItCarried() {
        assumeAdvertised(ObservationCapabilities.PRODUCE_ACKS);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            short[] modes = {-1, 0, 1, -1};
            for (int i = 0; i < modes.length; i++) {
                int expectedProduces = i + 1;
                traffic.sendProduceWithAcks(session, modes[i]);
                assertThat(probe.awaitMatching(seen -> produces(seen).size() >= expectedProduces, observationTimeout()))
                        .as("the Produce with acks=%d was observed", modes[i])
                        .isTrue();
            }
            List<ScenarioEvent.RequestObserved> produces = produces(probe.events());
            assertThat(produces).as("one RequestObserved per Produce").hasSize(modes.length);
            for (int i = 0; i < modes.length; i++) {
                assertThat(produces.get(i).produceAcks())
                        .as("the Produce %d was sent with acks=%d, so that is what it reports", i, modes[i])
                        .hasValue(modes[i]);
            }
        }
    }

    @Test
    default void onlyAProduceReportsAnAcknowledgmentMode() {
        assumeAdvertised(ObservationCapabilities.PRODUCE_ACKS);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            traffic.sendProduceWithAcks(session, (short) -1);
            traffic.sendFetches(session, 1);
            long boundary = traffic.lastRecordedSequence(session);
            List<ScenarioEvent> events = catchUp(probe, boundary);

            List<ScenarioEvent.RequestObserved> others = events.stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> !r.api().equals(KnownKafkaIds.PRODUCE))
                    .toList();
            assertThat(others).as("a request that is not a Produce was observed, so the check is not vacuous").isNotEmpty();
            assertThat(others.stream().filter(r -> r.produceAcks().isPresent()).count())
                    .as("a request that is not a Produce has no acknowledgment mode")
                    .isZero();
        }
    }

    @Test
    default void whereProduceAcksAreNotAdvertisedNoRequestReportsOne() {
        Assumptions.assumeFalse(
                createBackend().capabilities().supports(ObservationCapabilities.PRODUCE_ACKS),
                ObservationCapabilities.PRODUCE_ACKS + " is advertised, so the opposite promise does not apply");
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(ObservationCapabilities.REQUEST_OBSERVED),
                "request observation is not advertised, so there is nothing to carry it");
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            traffic.sendProduceWithAcks(session, (short) -1);
            long boundary = traffic.lastRecordedSequence(session);
            List<ScenarioEvent> events = catchUp(probe, boundary);

            assertThat(events).as("the stimulus was observed").isNotEmpty();
            assertThat(produces(events).stream().filter(r -> r.produceAcks().isPresent()).count())
                    .as("%s is not advertised, so no request may report an acknowledgment mode", ObservationCapabilities.PRODUCE_ACKS)
                    .isZero();
        }
    }

    private static List<ScenarioEvent.RequestObserved> produces(List<ScenarioEvent> events) {
        return events.stream()
                .filter(ScenarioEvent.RequestObserved.class::isInstance)
                .map(ScenarioEvent.RequestObserved.class::cast)
                .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                .toList();
    }
}
