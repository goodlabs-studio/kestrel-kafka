// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The raw half of a native producer actor: a bootstrap connection used only to learn the partition's leader, and the one connection
 * to that leader a raw Produce is sent on. It counts the times the peer ended that connection under an outstanding request. A close
 * this object itself causes (cleanup, cancellation) is never counted as the peer's.
 */
final class RawProducer {
    /** What one raw Produce observed: the response's error or a peer close, and how long it took. */
    record Outcome(OptionalInt responseError, boolean peerClosed, int elapsedMillis, int disconnectsBefore, int disconnectsObserved) {}

    private final WireConnection bootstrap;
    private final AtomicInteger disconnects = new AtomicInteger();
    private volatile boolean closing;
    private volatile WireConnection leader;

    RawProducer(WireConnection bootstrap) { this.bootstrap = bootstrap; }

    WireConnection bootstrap() { return bootstrap; }
    int disconnects() { return disconnects.get(); }

    /** The connection a raw Produce will use, replacing any earlier one. */
    WireConnection connectTo(String address, int timeoutMillis) throws IOException {
        var next = WireConnection.open(address, timeoutMillis);
        var previous = leader;
        leader = next;
        if (previous != null) previous.close();
        return next;
    }

    /** Send the request and classify how it ended. A timeout, or anything that is neither a response nor a peer close, is a failure. */
    Outcome produce(WireConnection connection, String topic, int partition, String value, int requestMillis, int socketMillis) throws IOException {
        int before = disconnects.get();
        long start = System.nanoTime();
        try {
            int error = WireOperations.rawProduce(connection, topic, partition, value, requestMillis, socketMillis);
            return new Outcome(OptionalInt.of(error), false, elapsed(start), before, disconnects.get());
        } catch (EOFException | SocketException ended) {
            if (closing) throw ended;
            disconnects.incrementAndGet();
            return new Outcome(OptionalInt.empty(), true, elapsed(start), before, disconnects.get());
        }
    }
    private static int elapsed(long startNanos) {
        return (int) Math.min(Integer.MAX_VALUE, java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
    }

    /** Stop everything this object owns; what the peer did before this is already counted, and nothing after is. */
    void close() {
        closing = true;
        var current = leader;
        if (current != null) current.close();
        bootstrap.close();
    }
    /** The hook that unblocks a raw request that is still waiting. */
    void cancel() {
        closing = true;
        var current = leader;
        if (current != null) current.close();
    }
}
