// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.time.Duration;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;

/**
 * How a backend's test class makes the backend handle a request whose response a rule retains across the peer's close, and
 * closes that peer's connection the ways a TCP peer can, which {@link RetainedResponseContract} needs and the suite cannot do
 * itself (ADR-0015 amendment, "retention across a peer close"). For a real backend this is a plain socket that sent one request
 * written by hand and decides how it ends; for a double it is whatever makes the double behave as that peer would.
 *
 * <p>A request is <em>started</em> and not awaited: a withheld response does not arrive, so the peer waits in the background.
 */
public interface RetentionTraffic extends TrafficClock {

    /**
     * Starts one request of {@code api} on a connection of its own that no other request uses, and returns once it has been
     * sent, not once it was answered. The backend may retain only APIs it advertises the retention cell for.
     */
    RetainedPeer start(ClusterSession session, int api);

    /** What the peer is and does: the client of one request, and a TCP endpoint that may end in any of three ways. */
    interface RetainedPeer {

        /** Whether the peer has read a whole answer to its request, without waiting. */
        boolean answered();

        /** Waits up to {@code timeout} for a whole answer; false if none came. */
        boolean awaitAnswer(Duration timeout);

        /** Closes the connection in order (a FIN in both directions): the peer reads nothing more. */
        void close();

        /**
         * Shuts down only the sending side (a FIN) and keeps the receiving side open: a half-closed peer that can still read. What
         * the backend sees is the same end of stream as {@link #close()}; whether bytes written afterwards reach this peer is not
         * something the backend may claim.
         */
        void halfClose();

        /** Resets the connection (an RST): nothing can be written to it any more. */
        void reset();

        /**
         * Makes the next write of the backend to this peer's connection fail, without this peer closing it and without the backend
         * observing a close of the peer: the backend's own socket is what fails.
         */
        void failBackendWrite(ClusterSession session);
    }
}
