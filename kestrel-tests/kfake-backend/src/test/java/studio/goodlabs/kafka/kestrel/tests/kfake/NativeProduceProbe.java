package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.OptionalInt;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.RecordBatch;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

/**
 * One Produce request written by hand on a raw connection, and its response read exactly as encoded. Nothing here is a
 * Kafka client: no retry, no interpretation of an error code, so what the backend answered is what is returned. It exists
 * because a Kafka client absorbs some codes (a duplicate sequence number is an acknowledged duplicate to it), and the
 * injection of such a code can be proven only by reading the response itself.
 */
final class NativeProduceProbe {

    /** Version 7: not flexible, names its topics, and carries the error code of each partition. */
    private static final short VERSION = 7;

    private NativeProduceProbe() {}

    /** The error code of {@code topic}-{@code partition} in the answer to one Produce of one record, sent to {@code address}. */
    static OptionalInt errorCode(String address, String topic, int partition) {
        int colon = address.lastIndexOf(':');
        ProduceRequestData data = new ProduceRequestData()
                .setAcks((short) 1)
                .setTimeoutMs(10_000)
                .setTransactionalId(null);
        MemoryRecords records = MemoryRecords.withRecords(
                RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, new SimpleRecord("native".getBytes()));
        ProduceRequestData.TopicProduceData topicData = new ProduceRequestData.TopicProduceData().setName(topic);
        topicData.partitionData().add(new ProduceRequestData.PartitionProduceData().setIndex(partition).setRecords(records));
        data.topicData().add(topicData);
        ProduceRequest request = new ProduceRequest.Builder(VERSION, VERSION, data).build(VERSION);
        RequestHeader header = new RequestHeader(ApiKeys.PRODUCE, VERSION, "kestrel-native-probe", 1);
        ByteBuffer frame = request.serializeWithHeader(header);

        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 10_000);
            socket.setSoTimeout(10_000);
            OutputStream out = socket.getOutputStream();
            byte[] size = ByteBuffer.allocate(4).putInt(frame.remaining()).array();
            out.write(size);
            byte[] body = new byte[frame.remaining()];
            frame.get(body);
            out.write(body);
            out.flush();

            DataInputStream in = new DataInputStream(socket.getInputStream());
            int length = in.readInt();
            byte[] answer = new byte[length];
            in.readFully(answer);
            ByteBuffer buffer = ByteBuffer.wrap(answer);
            ResponseHeader responseHeader = ResponseHeader.parse(buffer, ApiKeys.PRODUCE.responseHeaderVersion(VERSION));
            if (responseHeader.correlationId() != 1) {
                throw new AssertionError("the response answers another request: correlation id " + responseHeader.correlationId());
            }
            ProduceResponse response = new ProduceResponse(
                    new org.apache.kafka.common.message.ProduceResponseData(new ByteBufferAccessor(buffer), VERSION));
            for (var topicResponse : response.data().responses()) {
                if (!topicResponse.name().equals(topic)) {
                    continue;
                }
                for (var partitionResponse : topicResponse.partitionResponses()) {
                    if (partitionResponse.index() == partition) {
                        return OptionalInt.of(partitionResponse.errorCode());
                    }
                }
            }
            return OptionalInt.empty();
        } catch (IOException e) {
            throw new AssertionError("the native Produce got no answer: " + e, e);
        }
    }
}
