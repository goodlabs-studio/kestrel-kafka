package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.DetailRequest;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The acknowledgements a Produce required (acks 0, 1 or -1) are reported on its {@code RequestObserved} (ADR-0006,
 * amendment of #56). Required of a backend that advertises {@link ObservationCapabilities#PRODUCE_ACKS}.
 *
 * <p>The independent evidence is the request itself ({@link DetailRequest#carries()}): three Produce requests that differ
 * only in their acks, written by hand. Acks 0 is a carried value, not an absent one, and it is the one that has no response.
 */
public interface ProduceAcksContract extends RequestDetailsFixture {

    @Test
    default void eachProduceCarriesTheAcksItRequiredAndTheThreeAreDistinguishable() {
        assumeAdvertised(ObservationCapabilities.PRODUCE_ACKS);

        List<ScenarioEvent.RequestObserved> observed = observedFor(
                DetailRequest.PRODUCE_ACKS_NONE, DetailRequest.PRODUCE_ACKS_LEADER, DetailRequest.PRODUCE_ACKS_ALL);

        assertThat(observed.get(0).details().produceAcks()).as("acks 0 is a carried value, not an absent one").hasValue(0);
        assertThat(observed.get(1).details().produceAcks()).hasValue(1);
        assertThat(observed.get(2).details().produceAcks()).as("acks -1 is all, as the wire holds it").hasValue(-1);
    }

    @Test
    default void aRequestThatIsNotAProduceCarriesNoAcks() {
        assumeAdvertised(ObservationCapabilities.PRODUCE_ACKS);

        List<ScenarioEvent.RequestObserved> observed = observedFor(
                DetailRequest.END_TXN_ABORT, DetailRequest.METADATA_TWO_TOPICS, DetailRequest.OFFSET_FETCH_V7_GROUP,
                DetailRequest.FIND_COORDINATOR_V1_GROUP, DetailRequest.LIST_OFFSETS_THREE_PARTITIONS);

        assertThat(observed).allSatisfy(r -> assertThat(r.details().produceAcks())
                .as("%s has no acks, so none is reported (not 0)", r.api())
                .isEmpty());
    }

    @Test
    default void anUnmodifiedProducersRequestCarriesTheAcksItWasConfiguredWith() {
        assumeAdvertised(ObservationCapabilities.PRODUCE_ACKS);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(
                    session, studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition.live());

            traffic.sendRequest(session);

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            List<ScenarioEvent.RequestObserved> produces = probe.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> r.api().value() == 0)
                    .toList();
            assertThat(produces).isNotEmpty();
            assertThat(produces).allSatisfy(produce -> assertThat(produce.details().produceAcks())
                    .as("the ordinary Produce of the contract suite is sent with acks=all, which is what the wire carried")
                    .hasValue(-1));
        }
    }
}
