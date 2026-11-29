// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.List;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.ConnectionTraffic;

/**
 * A client of the broker at the level a connection fault acts on: a plain TCP connection to a bootstrap address that
 * sends one Kafka request ({@code ApiVersions} v0, a frame the protocol defines) and reads the answer. What a close at
 * accept looks like to it is a connect that succeeds and a first read that ends with a reset or no byte.
 */
final class RawConnectionTraffic implements ConnectionTraffic {

    private static final int CONNECT_MILLIS = 10_000;
    private static final int READ_MILLIS = 10_000;

    @Override
    public Connection connect(ClusterSession session) {
        List<String> addresses = session.bootstrapEndpoints().addresses();
        return connect(addresses.get(0));
    }

    @Override
    public Connection connect(String address) {
        int colon = address.lastIndexOf(':');
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))),
                    CONNECT_MILLIS);
            socket.setSoTimeout(READ_MILLIS);
        } catch (java.net.SocketException e) {
            // A connection refused at accept is accepted by the kernel and reset at once; on a fast loopback the reset
            // can reach the client before connect() reports success, so the connect itself ends with a reset. That is
            // the refusal seen one step early: the returned connection has ended and its first exchange says so (the
            // socket is not connected, so answered() is false). Anything that is not a reset still fails.
            String message = String.valueOf(e.getMessage()).toLowerCase(java.util.Locale.ROOT);
            if (!message.contains("reset")) {
                throw new AssertionError("the connect itself must succeed (a refusal is a close at accept): " + e, e);
            }
        } catch (IOException e) {
            throw new AssertionError("the connect itself must succeed (a refusal is a close at accept): " + e, e);
        }
        return new Connection() {
            private int correlation;

            /**
             * What the reader thread has taken off the socket, reply by reply, with the time each reply's latest byte
             * arrived. The test thread only asks for it: when the host schedules the test thread is not evidence of when
             * the broker sent (#257).
             */
            private final Object lock = new Object();
            private final java.util.ArrayDeque<ReplyState> replies = new java.util.ArrayDeque<>();
            private Thread reader;
            private boolean ended;

            private final class ReplyState {
                final byte[] head = new byte[4];
                int received;      // bytes of the reply (size prefix included)
                int expected = -1; // the whole frame, once its size prefix is in
                final java.util.List<Reply.Arrival> arrivals = new java.util.ArrayList<>();

                boolean complete() {
                    return expected >= 0 && received >= expected;
                }
            }

            private void startReader() {
                synchronized (lock) {
                    if (reader != null) {
                        return;
                    }
                    reader = new Thread(this::read, "raw-connection-reader");
                    reader.setDaemon(true);
                    reader.start();
                }
            }

            private void read() {
                byte[] buffer = new byte[256];
                try {
                    InputStream in = socket.getInputStream();
                    while (true) {
                        int n;
                        try {
                            n = in.read(buffer);
                        } catch (java.net.SocketTimeoutException quiet) {
                            continue; // a stall is silence; the read timeout of the connect is for answered()
                        }
                        long at = System.nanoTime();
                        if (n < 0) {
                            break;
                        }
                        synchronized (lock) {
                            feed(buffer, n, at);
                            lock.notifyAll();
                        }
                    }
                } catch (IOException e) {
                    // a reset, or the socket closed under the reader: the connection ended
                }
                synchronized (lock) {
                    ended = true;
                    lock.notifyAll();
                }
            }

            /** Splits what arrived into replies. Call with the lock held. */
            private void feed(byte[] bytes, int count, long at) {
                int i = 0;
                while (i < count) {
                    ReplyState current = replies.peekLast();
                    if (current == null || current.complete()) {
                        current = new ReplyState();
                        replies.addLast(current);
                    }
                    int want = current.expected < 0 ? 4 - current.received : current.expected - current.received;
                    int take = Math.min(want, count - i);
                    if (current.expected < 0) {
                        System.arraycopy(bytes, i, current.head, current.received, take);
                    }
                    current.received += take;
                    current.arrivals.add(new Reply.Arrival(current.received, at));
                    i += take;
                    if (current.expected < 0 && current.received == 4) {
                        current.expected = 4 + ByteBuffer.wrap(current.head).getInt();
                    }
                }
            }

            private byte[] frame() {
                ByteBuffer frame = ByteBuffer.allocate(4 + 10);
                frame.putInt(10).putShort((short) 18).putShort((short) 0).putInt(++correlation).putShort((short) -1);
                return frame.array();
            }

            @Override
            public int requestBytes() {
                return 4 + 10;
            }

            @Override
            public void send() {
                startReader();
                try {
                    OutputStream out = socket.getOutputStream();
                    out.write(frame());
                    out.flush();
                } catch (IOException e) {
                    synchronized (lock) {
                        ended = true;
                    }
                }
            }

            @Override
            public Reply awaitReply(java.time.Duration wait) {
                long deadline = System.nanoTime() + wait.toNanos();
                synchronized (lock) {
                    while (true) {
                        ReplyState head = replies.peekFirst();
                        boolean complete = head != null && head.complete();
                        long left = deadline - System.nanoTime();
                        if (complete || ended || left <= 0) {
                            if (complete) {
                                replies.pollFirst();
                            }
                            int bytes = head == null ? 0 : head.received;
                            return new Reply(bytes, complete, ended && !complete,
                                    head == null ? java.util.List.of() : java.util.List.copyOf(head.arrivals));
                        }
                        try {
                            lock.wait(Math.max(1, left / 1_000_000));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                    }
                }
            }

            @Override
            public boolean answered() {
                try {
                    DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                    ByteBuffer frame = ByteBuffer.allocate(4 + 10);
                    frame.putInt(10).putShort((short) 18).putShort((short) 0).putInt(++correlation).putShort((short) -1);
                    out.write(frame.array());
                    out.flush();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    int size = in.readInt();
                    if (size < 4) {
                        return false;
                    }
                    in.readFully(new byte[size]); // the whole frame, so the next request on this connection reads its own
                    return true;
                } catch (IOException e) {
                    // The connection ended or was reset before an answer arrived. A timeout is not that: it is a broker
                    // that neither answered nor closed, which a refusal never is.
                    if (e instanceof java.net.SocketTimeoutException) {
                        throw new AssertionError("neither answered nor closed within " + READ_MILLIS + " ms", e);
                    }
                    return false;
                }
            }

            @Override
            public void close() {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // nothing to release
                }
            }
        };
    }
}
