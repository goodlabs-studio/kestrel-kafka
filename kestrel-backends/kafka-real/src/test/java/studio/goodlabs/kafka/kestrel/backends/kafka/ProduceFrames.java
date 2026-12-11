// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.nio.ByteBuffer;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.RequestHeaderData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaRecordsFixture;

/** Raw Produce requests written with the Kafka client's own message classes, with as many partitions as a test needs. */
final class ProduceFrames {

    static final short VERSION = 9;

    private ProduceFrames() {}

    /** A Produce request for topic {@code t}, partitions 0 to {@code partitions - 1}, without its length prefix. */
    static byte[] payload(int correlationId, int partitions, short acks) {
        RequestHeaderData header = new RequestHeaderData().setRequestApiKey(ApiKeys.PRODUCE.id).setRequestApiVersion(VERSION)
                .setCorrelationId(correlationId).setClientId("selection-test");
        ProduceRequestData.TopicProduceData topic = new ProduceRequestData.TopicProduceData().setName("t");
        for (int partition = 0; partition < partitions; partition++) {
            topic.partitionData().add(KafkaRecordsFixture.withoutRecords(new ProduceRequestData.PartitionProduceData().setIndex(partition)));
        }
        ProduceRequestData data = new ProduceRequestData().setAcks(acks).setTimeoutMs(1_000);
        data.topicData().add(topic);
        ObjectSerializationCache cache = new ObjectSerializationCache();
        short headerVersion = ApiKeys.PRODUCE.requestHeaderVersion(VERSION);
        ByteBuffer buffer = ByteBuffer.allocate(header.size(cache, headerVersion) + data.size(cache, VERSION));
        ByteBufferAccessor writable = new ByteBufferAccessor(buffer);
        header.write(writable, cache, headerVersion);
        data.write(writable, cache, VERSION);
        return buffer.array();
    }

    /** The same request with its 4-byte length prefix, as it is written to a socket. */
    static byte[] framed(int correlationId, int partitions, short acks) {
        byte[] payload = payload(correlationId, partitions, acks);
        return ByteBuffer.allocate(4 + payload.length).putInt(payload.length).put(payload).array();
    }
}
