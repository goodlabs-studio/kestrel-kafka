// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

/**
 * Why a hold reached its terminal state. Release is only ever requested (release on signal is the only release a
 * backend offers so far); a discard is only ever the definitive loss of the data-plane connection that carried the
 * request, or the close of the session. Losing a harness's control connection is neither: it ends the session, and
 * the cause is then {@link #SESSION_CLOSED}.
 */
public enum HoldCause {
    /** An explicit release. */
    RELEASE_REQUESTED,
    /** The SUT's Kafka data-plane connection was definitively lost (closed or reset). A half-open peer is not detected. */
    CONNECTION_LOST,
    /** The session closed with the hold unresolved. */
    SESSION_CLOSED,
    /** The release bound of a timed hold passed first (D2-09, D2-10): a release, never a discard. */
    BOUND_EXPIRED,
    /**
     * The retention bound of a response retained across the peer's close passed first (ADR-0015 amendment): a discard, nothing
     * is written. Only a hold that asked for retention ends this way.
     */
    RETENTION_EXPIRED
}
