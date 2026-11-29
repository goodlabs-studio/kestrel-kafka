// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

/** Why a connection closed, as far as the backend can tell. */
public enum ConnectionCloseReason {
    /** A fault rule closed it. */
    FAULT,
    /** The peer closed it. */
    PEER,
    /** The backend shut down. */
    SHUTDOWN,
    /** The broker the connection was to was removed from the cluster. */
    BROKER_REMOVED,
    /** A connection rule closed it at accept, before any byte was read (ADR-0015 amendment, D2-01). It names no request. */
    REFUSED,
    /**
     * The broker is still a member of the cluster, but an explicit availability transition closed the connection in
     * order. Its cause is the transition, not the socket: a close that merely looks the same is {@link #PEER}.
     */
    BROKER_UNAVAILABLE,
    /**
     * An explicit simulated crash reset the connection. An unexpected reset the backend did not cause does not
     * establish that a broker crashed and is never recorded as this.
     */
    BROKER_CRASHED,
    /**
     * An explicit mutation closed the broker's connections in order; the broker stayed a member of the cluster and
     * stayed available. It is neither an outage ({@link #BROKER_UNAVAILABLE}) nor a fault.
     */
    CONNECTIONS_CLOSED
}
