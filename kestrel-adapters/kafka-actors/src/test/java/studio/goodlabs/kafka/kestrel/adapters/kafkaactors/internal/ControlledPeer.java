// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.protocol.ApiKeys;

/**
 * A controlled Kafka peer that withholds every response. For each connection it reads one complete request frame, checks that it is
 * a Metadata request, signals that it has been received, and then holds the connection open, without answering, until the client
 * closes it, which it also signals. The tests therefore act on evidence (the request arrived; the connection was closed), never on
 * elapsed time. The only timeouts here are watchdogs that bound a failing test.
 *
 * <p>Only end-of-stream, or a reset of the connection while it is being held, is evidence that the client closed it. Any other byte,
 * or any other I/O failure, in either phase is a failure of the exchange and is reported as one, never as closure. Closing the peer
 * verifies that every thread it started has ended and reports it if one has not.
 */
final class ControlledPeer implements AutoCloseable {
    static final long WATCHDOG_SECONDS = 15;

    private final ServerSocket server;
    private final int expected;
    private final CountDownLatch received;
    private final CountDownLatch closedByClient;
    private final List<Socket> sockets = new ArrayList<>();
    private final List<Thread> handlers = new ArrayList<>();
    private final Thread acceptor;
    private volatile Throwable failure;
    private volatile boolean tearingDown;

    ControlledPeer(int expectedConnections) throws IOException {
        this.expected = expectedConnections;
        this.server = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
        this.received = new CountDownLatch(expectedConnections);
        this.closedByClient = new CountDownLatch(expectedConnections);
        this.acceptor = new Thread(this::acceptAll, "controlled-peer-acceptor");
        this.acceptor.setDaemon(true);
        this.acceptor.start();
    }

    String address() { return "127.0.0.1:" + server.getLocalPort(); }

    private void acceptAll() {
        try {
            for (int i = 0; i < expected; i++) {
                Socket socket = server.accept();
                synchronized (sockets) { sockets.add(socket); }
                var handler = new Thread(() -> serve(socket), "controlled-peer-connection-" + i);
                handler.setDaemon(true);
                synchronized (handlers) { handlers.add(handler); }
                handler.start();
            }
        } catch (IOException closed) {
            if (!tearingDown) fail(closed); // the listener failing while the test still runs is not the test closing it
        }
    }

    private void fail(Throwable invalid) {
        if (failure == null) failure = invalid;
        // Release both waits at once: the test reports the failure instead of waiting out its watchdog.
        while (received.getCount() > 0) received.countDown();
        while (closedByClient.getCount() > 0) closedByClient.countDown();
    }

    private void serve(Socket socket) {
        var in = phaseRequest(socket);
        if (in == null) return;
        phaseHold(in);
    }

    /** Read one complete Metadata request and signal it. Any failure here is a failure of the exchange, never closure evidence. */
    private DataInputStream phaseRequest(Socket socket) {
        try {
            var in = new DataInputStream(socket.getInputStream());
            int length = in.readInt();
            var frame = new byte[length];
            in.readFully(frame);
            short apiKey = (short) (((frame[0] & 0xff) << 8) | (frame[1] & 0xff));
            if (apiKey != ApiKeys.METADATA.id) throw new IllegalStateException("the withheld request is not Metadata: api key " + apiKey);
            received.countDown();
            return in;
        } catch (IOException | RuntimeException invalid) {
            if (!tearingDown) fail(new IllegalStateException("the request was not read in full: " + invalid, invalid));
            return null;
        }
    }

    /** Hold the connection until the client ends it. Only end-of-stream or a reset is the client having closed its end. */
    private void phaseHold(DataInputStream in) {
        try {
            int next = in.read();
            if (next != -1) {
                fail(new IllegalStateException("the client sent more bytes while its request was unanswered (first: " + next + ")"));
                return;
            }
            closedByClient.countDown();
        } catch (SocketException reset) {
            if (!tearingDown) closedByClient.countDown(); // a reset by the client is also the client having closed its end
        } catch (IOException other) {
            if (!tearingDown) fail(new IllegalStateException("the held connection failed without being closed by the client: " + other, other));
        }
    }

    /** Block until every expected connection has delivered one complete, valid request. */
    void awaitRequests() throws InterruptedException {
        if (!received.await(WATCHDOG_SECONDS, TimeUnit.SECONDS)) throw new AssertionError("the peer did not receive every request: " + failure);
        if (failure != null) throw new AssertionError(failure);
    }

    /** Block until every expected connection has been closed by its client. */
    void awaitClosed() throws InterruptedException {
        if (!closedByClient.await(WATCHDOG_SECONDS, TimeUnit.SECONDS)) throw new AssertionError("a client connection was not closed: " + failure);
        if (failure != null) throw new AssertionError(failure);
    }

    /**
     * Stop accepting first, so no connection can appear after the sets below are taken; then end every connection and join every
     * thread. A thread that has not ended, or an interruption while waiting for one, is reported rather than ignored.
     */
    @Override public void close() {
        tearingDown = true;
        var problems = new ArrayList<String>();
        boolean interrupted = false;
        try { server.close(); } catch (IOException ignored) { /* the listener is being closed */ }
        interrupted |= join(acceptor, problems);
        List<Socket> open;
        synchronized (sockets) { open = List.copyOf(sockets); }
        for (var socket : open) { try { socket.close(); } catch (IOException ignored) { /* the connection is being closed */ } }
        List<Thread> running;
        synchronized (handlers) { running = List.copyOf(handlers); }
        for (var handler : running) interrupted |= join(handler, problems);
        if (interrupted) Thread.currentThread().interrupt();
        if (!problems.isEmpty()) throw new AssertionError("the controlled peer did not shut down completely: " + problems);
    }

    private static boolean join(Thread thread, List<String> problems) {
        boolean interrupted = false;
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(WATCHDOG_SECONDS);
        while (thread.isAlive()) {
            long left = end - System.nanoTime();
            if (left <= 0) { problems.add(thread.getName() + " is still running"); return interrupted; }
            try { TimeUnit.NANOSECONDS.timedJoin(thread, left); }
            catch (InterruptedException e) { interrupted = true; }
        }
        return interrupted;
    }
}
