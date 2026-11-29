// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

/**
 * How a fault is delivered, because the strength of what it proves depends on the path it took. Two scenarios that
 * look the same to a client can exercise different paths: an error raised inside the client after a real round trip
 * never crossed the wire, and a client that gave up waiting never had a response taken from it. Evidence must name its
 * mechanism, and a mechanism cannot be used to claim more than it exercised.
 */
public enum InjectionMechanism {
    /** Nothing is injected. */
    NONE,
    /** A fault raised inside the client (an interceptor, a wrapper): the wire and the broker are untouched. */
    CLIENT_SIDE,
    /** A real broker response is lost or withheld between the broker and the client, before or after the broker applied the request. */
    WIRE_LOSS,
    /** The backend fabricates a protocol-correct response: the client sees it on the wire, but the broker did not produce it. */
    SYNTHETIC_BROKER_RESPONSE,
    /** The broker produces the behaviour itself, from its own state. */
    BROKER_STATE,
    /** Cluster membership, leadership or topic lifecycle is changed. */
    TOPOLOGY,
    /** A connection-level fault: refused, stalled, closed. */
    TRANSPORT;

    /** What a piece of evidence might be used to assert. */
    public enum Claim {
        /** An error code that the broker generated from its own state reached the client. */
        BROKER_ORIGINATED_ERROR,
        /** A response with a given error code crossed the wire to the client, whoever produced it. */
        ERROR_RESPONSE_REACHED_CLIENT_ON_THE_WIRE,
        /** A real broker response was taken from the client on the wire. */
        RESPONSE_LOST_ON_THE_WIRE,
        /** The client's own retry path ran. */
        CLIENT_RETRY_PATH_EXERCISED
    }

    /** Whether evidence produced through this mechanism can establish the claim. */
    public boolean canEstablish(Claim claim) {
        return switch (claim) {
            case BROKER_ORIGINATED_ERROR -> this == BROKER_STATE;
            case ERROR_RESPONSE_REACHED_CLIENT_ON_THE_WIRE -> this == BROKER_STATE || this == SYNTHETIC_BROKER_RESPONSE;
            case RESPONSE_LOST_ON_THE_WIRE -> this == WIRE_LOSS;
            case CLIENT_RETRY_PATH_EXERCISED -> this != NONE;
        };
    }
}
