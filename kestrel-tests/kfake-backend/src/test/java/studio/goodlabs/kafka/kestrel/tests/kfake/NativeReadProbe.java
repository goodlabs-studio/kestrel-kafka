package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.RequestHeader;
import studio.goodlabs.kafka.kestrel.contract.ReadHoldContract;

/**
 * One read request written by hand on a connection of its own (ListOffsets, OffsetFetch, FindCoordinator), whose answer is
 * read by a thread of its own: what a held request needs a client to be, and no client library interprets or retries it.
 */
final class NativeReadProbe implements ReadHoldContract.PendingRead {

    private static final int CORRELATION = 7;
    private static final String GROUP = "read-hold-group";

    private final Socket socket;
    private final CountDownLatch finished = new CountDownLatch(1);
    private final AtomicInteger answered = new AtomicInteger(Integer.MIN_VALUE);
    private volatile boolean whole;

    private NativeReadProbe(Socket socket) {
        this.socket = socket;
    }

    static NativeReadProbe start(String address, int api) {
        ApiKeys key;
        short version;
        ApiMessage data;
        switch (api) {
            case 2:
                key = ApiKeys.LIST_OFFSETS;
                version = 6;
                data = new ListOffsetsRequestData()
                        .setReplicaId(-1)
                        .setIsolationLevel((byte) 0)
                        .setTopics(List.of(new ListOffsetsRequestData.ListOffsetsTopic()
                                .setName("contract-topic")
                                .setPartitions(List.of(new ListOffsetsRequestData.ListOffsetsPartition()
                                        .setPartitionIndex(0)
                                        .setCurrentLeaderEpoch(-1)
                                        .setTimestamp(-1L)))));
                break;
            case 9:
                key = ApiKeys.OFFSET_FETCH;
                version = 7;
                data = new OffsetFetchRequestData().setGroupId(GROUP).setTopics(null).setRequireStable(false);
                break;
            case 10:
                key = ApiKeys.FIND_COORDINATOR;
                version = 3;
                data = new FindCoordinatorRequestData().setKey(GROUP).setKeyType((byte) 0);
                break;
            default:
                throw new IllegalArgumentException("no read request for api " + api);
        }
        RequestHeader header = new RequestHeader(key, version, "kestrel-read-hold", CORRELATION);
        ObjectSerializationCache cache = new ObjectSerializationCache();
        short headerVersion = header.headerVersion();
        int size = header.data().size(cache, headerVersion) + data.size(cache, version);
        ByteBuffer frame = ByteBuffer.allocate(size);
        ByteBufferAccessor accessor = new ByteBufferAccessor(frame);
        header.data().write(accessor, cache, headerVersion);
        data.write(accessor, cache, version);
        byte[] body = frame.array();

        int colon = address.lastIndexOf(':');
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 10_000);
            OutputStream out = socket.getOutputStream();
            out.write(ByteBuffer.allocate(4).putInt(body.length).array());
            out.write(body);
            out.flush();
        } catch (IOException e) {
            throw new AssertionError("the read request could not be sent", e);
        }
        NativeReadProbe probe = new NativeReadProbe(socket);
        Thread reader = new Thread(probe::read, "read-hold-client-" + api);
        reader.setDaemon(true);
        reader.start();
        return probe;
    }

    private void read() {
        try {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            int declared = in.readInt();
            byte[] answer = new byte[declared];
            in.readFully(answer);
            answered.set(ByteBuffer.wrap(answer).getInt(0));
            whole = true;
        } catch (IOException e) {
            // the connection ended before an answer was whole: the client was not answered
        } finally {
            try {
                socket.close();
            } catch (IOException ignored) {
                // closing a socket that is already gone
            }
            finished.countDown();
        }
    }

    @Override
    public boolean finished() {
        return finished.getCount() == 0;
    }

    @Override
    public boolean awaitAnswered(Duration timeout) {
        try {
            return finished.await(timeout.toMillis(), TimeUnit.MILLISECONDS) && whole;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Override
    public int correlation() {
        return CORRELATION;
    }

    @Override
    public Optional<Integer> answeredCorrelation() {
        return whole ? Optional.of(answered.get()) : Optional.empty();
    }
}
