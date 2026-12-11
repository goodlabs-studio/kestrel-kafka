// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.fixture.kafka;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.SimpleRecord;

/**
 * Builds and reads Produce record batches in tests, for the kafka-clients line the build runs against.
 *
 * <p>On this line (kafka-clients 4.3 and later) the record classes are in {@code org.apache.kafka.common.record.internal}; the other variant of
 * this file differs only in that import. Tests call this class rather than naming the record classes, so one test source
 * compiles on every supported line. The root build selects the variant ({@code kafkaRecordsFixture}).
 */
public final class KafkaRecordsFixture {

    /** The compression of a batch a test builds. */
    public enum Codec { NONE, GZIP }

    /** What a test reads from a batch it received: the producer identity and the number of records. */
    public record Batch(long producerId, short producerEpoch, int baseSequence, int count) {}

    /** The bytes of one batch of the current log format holding one record with {@code value} and no key. */
    public static ByteBuffer batch(Codec codec, byte[] value) {
        Compression compression = codec == Codec.GZIP ? Compression.gzip().build() : Compression.NONE;
        return MemoryRecords.withRecords(RecordBatch.CURRENT_MAGIC_VALUE, compression, new SimpleRecord(value)).buffer();
    }

    /** The bytes of one idempotent batch of the current log format, starting at {@code baseSequence}, one record per value. */
    public static ByteBuffer idempotentBatch(Codec codec, long producerId, short producerEpoch, int baseSequence, byte[]... values) {
        Compression compression = codec == Codec.GZIP ? Compression.gzip().build() : Compression.NONE;
        SimpleRecord[] records = new SimpleRecord[values.length];
        for (int i = 0; i < values.length; i++) {
            records[i] = new SimpleRecord(values[i]);
        }
        return MemoryRecords.withIdempotentRecords(compression, producerId, producerEpoch, baseSequence, records).buffer();
    }

    /** The bytes of one entry of the legacy v1 log format, which carries no producer identity. */
    public static ByteBuffer legacyBatch(byte[] value) {
        return MemoryRecords.withRecords(RecordBatch.MAGIC_VALUE_V1, Compression.NONE, new SimpleRecord(value)).buffer();
    }

    /** The batches {@code batches} holds, read by kafka-clients itself: the reference a reader of the same bytes is held to. */
    public static List<Batch> read(ByteBuffer batches) {
        return batches(withRecords(new ProduceRequestData.PartitionProduceData(), batches));
    }

    /** Sets the records of a Produce partition to {@code batches} (whole batches, back to back). */
    public static ProduceRequestData.PartitionProduceData withRecords(ProduceRequestData.PartitionProduceData partition, ByteBuffer batches) {
        return partition.setRecords(MemoryRecords.readableRecords(batches.duplicate()));
    }

    /** Sets the records of a Produce partition to none. */
    public static ProduceRequestData.PartitionProduceData withoutRecords(ProduceRequestData.PartitionProduceData partition) {
        return partition.setRecords(MemoryRecords.EMPTY);
    }

    /** The batches a Produce partition carries, in order. */
    public static List<Batch> batches(ProduceRequestData.PartitionProduceData partition) {
        List<Batch> batches = new ArrayList<>();
        for (RecordBatch batch : ((MemoryRecords) partition.records()).batches()) {
            Integer count = batch.countOrNull();
            batches.add(new Batch(batch.producerId(), batch.producerEpoch(), batch.baseSequence(), count == null ? 1 : count));
        }
        return List.copyOf(batches);
    }

    private KafkaRecordsFixture() {}
}
