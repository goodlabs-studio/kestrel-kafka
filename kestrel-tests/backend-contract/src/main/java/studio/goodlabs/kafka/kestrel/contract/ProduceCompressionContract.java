// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.DetailRequest;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ProduceCompression;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The compression codec each record batch of a Produce declared is reported on its {@code RequestObserved} (ADR-0006,
 * amendment of #56). Required of a backend that advertises {@link ObservationCapabilities#PRODUCE_COMPRESSION}.
 *
 * <p>The independent evidence is the request itself ({@link DetailRequest#carries()}): batches built by the Apache Kafka
 * client's own record classes with the codec named. The codec is read from the batch header, not guessed from the size of the
 * payload, so an uncompressed batch is a reported 0 and a request whose batches cannot be read reports none.
 */
public interface ProduceCompressionContract extends RequestDetailsFixture {

    @Test
    default void aCompressedBatchIsToldFromAnUncompressedOneByTheCodecItsHeaderDeclares() {
        assumeAdvertised(ObservationCapabilities.PRODUCE_COMPRESSION);

        List<ScenarioEvent.RequestObserved> observed =
                observedFor(DetailRequest.PRODUCE_ACKS_LEADER, DetailRequest.PRODUCE_GZIP);

        assertThat(observed.get(0).details().produceCompression())
                .as("an uncompressed batch declares codec 0, which is reported and is not an absent value")
                .isEqualTo(DetailRequest.PRODUCE_ACKS_LEADER.carries().produceCompression())
                .hasValueSatisfying(c -> assertThat(c.batches()).extracting(ProduceCompression.BatchCodec::codec)
                        .containsExactly(ProduceCompression.NONE));
        assertThat(observed.get(1).details().produceCompression())
                .isEqualTo(DetailRequest.PRODUCE_GZIP.carries().produceCompression())
                .hasValueSatisfying(c -> assertThat(c.batches()).extracting(ProduceCompression.BatchCodec::codec)
                        .containsExactly(ProduceCompression.GZIP));
    }

    @Test
    default void aRequestThatMixesCodecsReportsEachBatchWithItsPartitionInWireOrder() {
        assumeAdvertised(ObservationCapabilities.PRODUCE_COMPRESSION);

        ProduceCompression compression = detailsOf(DetailRequest.PRODUCE_GZIP_THEN_NONE).produceCompression()
                .orElseThrow(() -> new AssertionError("two readable batches report their codecs"));

        assertThat(compression).isEqualTo(DetailRequest.PRODUCE_GZIP_THEN_NONE.carries().produceCompression().orElseThrow());
        assertThat(compression.batches()).as("the first batch is gzip and the second is not")
                .extracting(ProduceCompression.BatchCodec::codec)
                .containsExactly(ProduceCompression.GZIP, ProduceCompression.NONE);
        assertThat(compression.truncated()).isFalse();
    }

    @Test
    default void aRequestThatIsNotAProduceCarriesNoCompression() {
        assumeAdvertised(ObservationCapabilities.PRODUCE_COMPRESSION);

        List<ScenarioEvent.RequestObserved> observed = observedFor(
                DetailRequest.END_TXN_COMMIT, DetailRequest.METADATA_TWO_TOPICS, DetailRequest.FIND_COORDINATOR_V4_TWO_GROUPS);

        assertThat(observed).allSatisfy(r -> assertThat(r.details().produceCompression())
                .as("%s has no record batch, so no codec is reported", r.api())
                .isEmpty());
    }
}
