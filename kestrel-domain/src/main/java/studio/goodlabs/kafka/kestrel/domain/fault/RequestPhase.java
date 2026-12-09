// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

/**
 * Where, in the processing of one request, a rule's action executes. These are request
 * stages only. Connection lifecycle is a different concept; see {@link ConnectionEvent}.
 *
 * <p>The phase decides what a client can conclude. Before apply nothing has happened; after apply the request has taken
 * effect, so an error or a lost connection there tells the client of a failure that did not occur, which is how an
 * ambiguous outcome is staged. Which actions a phase admits is enforced by {@link FaultRule}, and a backend advertises
 * each action per phase (ADR-0004).
 */
public enum RequestPhase {
    /** Before the broker processes the request or changes any state. The only phase where a request can be held. */
    BEFORE_APPLY,
    /** After the request's effects are applied to cluster state, before a response is produced. A failure injected here
     * leaves the effect in place. */
    AFTER_APPLY_BEFORE_RESPONSE,
    /** After the response exists, immediately before it is written to the connection. The only phase where a response can
     * be patched or withheld. */
    BEFORE_SEND
}
