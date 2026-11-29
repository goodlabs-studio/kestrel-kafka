// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;

/**
 * How a backend's test class makes a client connect to the backend the way an unmodified one does, which the
 * connection fault contract needs and the suite cannot do itself (ADR-0015 amendment, D2-01). For a real backend this
 * is a TCP connection to a bootstrap address that sends an {@code ApiVersions} request and reads the answer; for a
 * double it is whatever makes the double behave as that client would.
 */
public interface ConnectionTraffic extends TrafficClock {

    /** Connects to a broker of {@code session}: the connect itself is not what a refusal rejects, the first answer is. */
    Connection connect(ClusterSession session);

    /**
     * Connects to the broker listening at {@code hostAndPort} (an address a client reads from the cluster's metadata), so a
     * test can hold connections to one named broker of a cluster of several. A traffic that cannot leaves the default.
     */
    default Connection connect(String hostAndPort) {
        throw new UnsupportedOperationException("this traffic cannot connect to a named broker");
    }

    /**
     * What the client has received of the reply to its oldest unanswered request: how many bytes, whether the whole
     * reply frame (size prefix included) is in, and whether the peer ended the connection. {@code bytes} of a complete
     * reply is the size of the frame. {@code arrivals} says when those bytes reached the client, as the reader that does not
     * wait for the test thread saw them: a stall contract judges a hold on when bytes arrived, never on when the test
     * thread happened to look (#257). The witness is the reader's: it stamps when its read returned, so a JVM descheduled
     * as a whole can still stamp an early byte late, and it claims no more than that.
     */
    record Reply(int bytes, boolean complete, boolean ended, List<Arrival> arrivals) {

        /** After this arrival the client held {@code bytes} bytes of the reply, the latest taken at {@code nanos} ({@link System#nanoTime()}). */
        public record Arrival(int bytes, long nanos) {}

        /** When byte number {@code index} (1 is the first) arrived: the first arrival that brought the reply to that size. */
        public OptionalLong arrivalOfByte(int index) {
            for (Arrival arrival : arrivals) {
                if (arrival.bytes() >= index) {
                    return OptionalLong.of(arrival.nanos());
                }
            }
            return OptionalLong.empty();
        }
    }

    /** One client connection. */
    interface Connection extends AutoCloseable {

        /**
         * Sends one request and waits for its answer. True if the broker answered; false if the connection ended or
         * was reset before a single byte of an answer arrived (what a close at accept looks like to a client).
         */
        boolean answered();

        /**
         * Sends one request and returns at once (stall contracts, D2-04 to D2-08). The request is exactly
         * {@link #requestBytes()} bytes on the wire. A backend that cannot drive a stall leaves the default.
         */
        default void send() {
            throw new UnsupportedOperationException("this traffic cannot drive a stall");
        }

        /**
         * Reads the reply to the oldest request sent and not yet completely answered for at most {@code wait} (no
         * error on a timeout: the bytes that came are the answer, with when each arrived), and returns early once the reply is complete or the
         * peer ended the connection. A later call continues the same reply.
         */
        default Reply awaitReply(Duration wait) {
            throw new UnsupportedOperationException("this traffic cannot drive a stall");
        }

        /** The size on the wire of the request {@link #send()} sends. */
        default int requestBytes() {
            throw new UnsupportedOperationException("this traffic cannot drive a stall");
        }

        @Override
        void close();
    }
}
