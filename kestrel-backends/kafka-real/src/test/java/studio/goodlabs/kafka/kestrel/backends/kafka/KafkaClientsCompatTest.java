// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.nio.ByteBuffer;
import java.util.List;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.RequestHeader;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaClientsFixture;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaRecordsFixture;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaRecordsFixture.Codec;

/**
 * The backend reaches a few kafka-clients methods by the signature the client line on the classpath has, so one build runs on the
 * 3.x and 4.x lines. Whatever line this test runs on, each is held to the same kafka-clients method called directly.
 */
class KafkaClientsCompatTest {

    private static final byte[] VALUE = "v".getBytes();

    @Test
    void idempotentBatchesAreReadByKafka() {
        ProduceRequestData.PartitionProduceData partition = partition(concat(
                KafkaRecordsFixture.idempotentBatch(Codec.NONE, 4_000L, (short) 3, 0, VALUE, VALUE, VALUE),
                KafkaRecordsFixture.idempotentBatch(Codec.GZIP, 4_000L, (short) 3, 3, VALUE),
                KafkaRecordsFixture.idempotentBatch(Codec.NONE, 7_000L, (short) 0, 41, VALUE)));

        assertThat(KafkaClientsCompat.batches(partition))
                .containsExactly(
                        new KafkaClientsCompat.BatchHeader(4_000L, (short) 3, 0),
                        new KafkaClientsCompat.BatchHeader(4_000L, (short) 3, 3),
                        new KafkaClientsCompat.BatchHeader(7_000L, (short) 0, 41))
                .isEqualTo(kafkasReading(partition));
    }

    @Test
    void aBatchWithoutAProducerCarriesNoIdentity() {
        ProduceRequestData.PartitionProduceData partition = partition(KafkaRecordsFixture.batch(Codec.NONE, VALUE));

        assertThat(KafkaClientsCompat.batches(partition))
                .containsExactly(new KafkaClientsCompat.BatchHeader(
                        KafkaClientsCompat.NO_PRODUCER_ID, KafkaClientsCompat.NO_PRODUCER_EPOCH, -1))
                .isEqualTo(kafkasReading(partition));
    }

    @Test
    void aLegacyEntryIsReadByKafka() {
        ProduceRequestData.PartitionProduceData partition = partition(KafkaRecordsFixture.legacyBatch(VALUE));

        assertThat(KafkaClientsCompat.batches(partition)).hasSize(1).isEqualTo(kafkasReading(partition));
    }

    @Test
    void aTrailingPartialBatchEndsTheReadAsInKafka() {
        ByteBuffer whole = KafkaRecordsFixture.idempotentBatch(Codec.NONE, 9L, (short) 1, 5, VALUE);
        ByteBuffer cut = KafkaRecordsFixture.idempotentBatch(Codec.NONE, 9L, (short) 1, 6, VALUE).duplicate();
        cut.limit(cut.position() + cut.remaining() / 2);
        ProduceRequestData.PartitionProduceData partition = partition(concat(whole, cut));

        assertThat(KafkaClientsCompat.batches(partition))
                .containsExactly(new KafkaClientsCompat.BatchHeader(9L, (short) 1, 5))
                .isEqualTo(kafkasReading(partition));
    }

    @Test
    void aBatchKafkaCannotReadThrowsWhatKafkaThrows() {
        ByteBuffer corrupt = copy(KafkaRecordsFixture.idempotentBatch(Codec.NONE, 9L, (short) 1, 5, VALUE));
        corrupt.put(corrupt.position() + 16, (byte) 7); // the magic byte: no such log format
        ProduceRequestData.PartitionProduceData partition = partition(corrupt);

        Throwable direct = catchThrowable(() -> KafkaRecordsFixture.batches(partition));
        assertThat(direct).isInstanceOf(RuntimeException.class);
        assertThat(catchThrowable(() -> KafkaClientsCompat.batches(partition)))
                .isExactlyInstanceOf(direct.getClass())
                .hasMessage(direct.getMessage());
    }

    @Test
    void aPartitionWithoutRecordsCarriesNoBatches() {
        assertThat(KafkaClientsCompat.batches(KafkaRecordsFixture.withoutRecords(new ProduceRequestData.PartitionProduceData())))
                .isEmpty();
    }

    @Test
    void aTopicThatIsNamedCarriesNoTopicId() {
        assertThat(KafkaClientsCompat.topicId(new ProduceRequestData.TopicProduceData().setName("orders"))).isEmpty();
    }

    @Test
    void aRequestIsParsedByKafka() {
        short version = 9;
        ProduceRequestData data = new ProduceRequestData().setAcks((short) -1).setTimeoutMs(30_000);
        data.topicData().add(new ProduceRequestData.TopicProduceData().setName("orders"));
        ByteBuffer frame = KafkaClientsFixture.serializeWithHeader(new RequestHeader(ApiKeys.PRODUCE, version, "c", 1), data);

        ByteBuffer viaCompat = frame.duplicate();
        RequestHeader.parse(viaCompat);
        ByteBuffer direct = frame.duplicate();
        RequestHeader.parse(direct);

        assertThat(((ProduceRequest) KafkaClientsCompat.parseRequest(ApiKeys.PRODUCE, version, viaCompat)).data())
                .isEqualTo(((ProduceRequest) KafkaClientsFixture.parseRequest(ApiKeys.PRODUCE, version, direct)).data());
    }

    @Test
    void anApiVersionsAnswerIsParsedByKafka() {
        short version = 3;
        ApiVersionsResponseData answer = new ApiVersionsResponseData().setThrottleTimeMs(7);
        answer.apiKeys().add(new ApiVersionsResponseData.ApiVersion().setApiKey((short) 0).setMinVersion((short) 3).setMaxVersion((short) 11));

        assertThat(KafkaClientsCompat.parseApiVersionsResponse(serialize(answer, version), version)).isEqualTo(answer);
    }

    private static ProduceRequestData.PartitionProduceData partition(ByteBuffer batches) {
        return KafkaRecordsFixture.withRecords(new ProduceRequestData.PartitionProduceData().setIndex(0), batches);
    }

    private static List<KafkaClientsCompat.BatchHeader> kafkasReading(ProduceRequestData.PartitionProduceData partition) {
        return KafkaRecordsFixture.batches(partition).stream()
                .map(b -> new KafkaClientsCompat.BatchHeader(b.producerId(), b.producerEpoch(), b.baseSequence()))
                .toList();
    }

    private static ByteBuffer serialize(ApiMessage message, short version) {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        ByteBuffer buffer = ByteBuffer.allocate(message.size(cache, version));
        message.write(new ByteBufferAccessor(buffer), cache, version);
        return buffer.flip();
    }

    private static ByteBuffer concat(ByteBuffer... parts) {
        int size = 0;
        for (ByteBuffer part : parts) {
            size += part.remaining();
        }
        ByteBuffer all = ByteBuffer.allocate(size);
        for (ByteBuffer part : parts) {
            all.put(part.duplicate());
        }
        return all.flip();
    }

    private static ByteBuffer copy(ByteBuffer source) {
        ByteBuffer copy = ByteBuffer.allocate(source.remaining());
        copy.put(source.duplicate());
        return copy.flip();
    }
}
