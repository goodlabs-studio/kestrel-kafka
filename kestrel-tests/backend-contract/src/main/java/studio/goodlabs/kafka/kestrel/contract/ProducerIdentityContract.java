// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The producer identity a Produce carried is reported on its {@code RequestObserved}, read from
 * the request and not made up (ADR-0006). Required of a backend that advertises
 * {@link ObservationCapabilities#PRODUCER_IDENTITY}.
 *
 * <p>The independent evidence is the Kafka protocol itself: an idempotent producer sends one
 * producer id and epoch for the life of the producer and a base sequence that starts at 0 for a
 * partition and advances by the number of records sent, and a producer that is not idempotent
 * declares no identity ({@code -1}/{@code -1}). A backend that reports zeros for what it could
 * not read, one id per request, or a sequence that does not move fails here.
 */
public interface ProducerIdentityContract extends ObservationFixture {

    PartitionReference CONTRACT_PARTITION =
            new PartitionReference(new TopicReference.Resolved("contract-topic"), 0);

    @Test
    default void anIdempotentProducerCarriesOneIdentityAndAdvancingBaseSequences() {
        assumeAdvertised(ObservationCapabilities.PRODUCER_IDENTITY);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();
        int produces = 3;

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendIdempotentProduces(session, produces);

            List<ProducerIdentity> identities = awaitProduceIdentities(session, probe, traffic, produces);
            ProducerIdentity first = identities.get(0);
            assertThat(first.declared()).as("an idempotent producer declares its identity").isTrue();
            assertThat(first.transactionalId()).as("not a transactional producer").isEmpty();
            for (int i = 0; i < produces; i++) {
                ProducerIdentity identity = identities.get(i);
                assertThat(identity.producerId())
                        .as("one producer id for the life of the producer")
                        .isEqualTo(first.producerId());
                assertThat(identity.producerEpoch())
                        .as("one epoch while the producer is not fenced")
                        .isEqualTo(first.producerEpoch());
                assertThat(identity.completeBatches()).as("a small request is not truncated").isPresent();
                assertThat(identity.baseSequencesOf(CONTRACT_PARTITION))
                        .as("one record per Produce, so the base sequence of Produce %d", i)
                        .containsExactly(i);
            }
        }
    }

    @Test
    default void aProducerThatIsNotIdempotentDeclaresNoIdentityAndIsNotReportedAsZero() {
        assumeAdvertised(ObservationCapabilities.PRODUCER_IDENTITY);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendRequest(session);

            List<ProducerIdentity> identities = awaitProduceIdentities(session, probe, traffic, 1);
            assertThat(identities.get(0).declared())
                    .as("a producer that is not idempotent declares no identity: -1/-1, never a made-up id or a zero")
                    .isFalse();
            assertThat(identities.get(0).producerId()).isEqualTo(-1);
            assertThat(identities.get(0).producerEpoch()).isEqualTo((short) -1);
        }
    }

    @Test
    default void aRequestWithoutProducerIdentityIsNeverGivenOne() {
        assumeAdvertised(ObservationCapabilities.PRODUCER_IDENTITY);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.closeConnection(session);
            traffic.sendRequest(session);
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();

            assertThat(probe.events())
                    .filteredOn(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filteredOn(r -> !r.api().equals(KnownKafkaIds.PRODUCE))
                    .as("the requests that are not Produce (no identity on the wire) carry no producer identity")
                    .allSatisfy(r -> assertThat(r.producer()).isEmpty());
        }
    }

    private List<ProducerIdentity> awaitProduceIdentities(
            ClusterSession session, ObservationProbe probe, ObservationTraffic traffic, int expected) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
        List<ProducerIdentity> identities = probe.events().stream()
                .filter(ScenarioEvent.RequestObserved.class::isInstance)
                .map(ScenarioEvent.RequestObserved.class::cast)
                .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                .map(r -> r.producer()
                        .orElseThrow(() -> new AssertionError("a Produce was observed without its producer identity: " + r)))
                .toList();
        assertThat(identities).as("the Produce requests of the stimulus").hasSizeGreaterThanOrEqualTo(expected);
        // The client may have made requests of its own before the stimulus; only the last Produces count.
        return identities.subList(identities.size() - expected, identities.size());
    }
}
