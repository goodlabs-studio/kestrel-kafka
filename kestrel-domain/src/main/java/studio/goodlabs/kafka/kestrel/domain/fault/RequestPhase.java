// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

/**
 * Where, in the processing of one request, a rule's action executes. These are request
 * stages only. Connection lifecycle is a different concept; see {@link ConnectionEvent}.
 */
public enum RequestPhase {
    /** Before the broker processes the request or changes any state. */
    BEFORE_APPLY,
    /** After the request's effects are applied to cluster state, before a response is produced. */
    AFTER_APPLY_BEFORE_RESPONSE,
    /** After the response exists, immediately before it is written to the connection. */
    BEFORE_SEND
}
