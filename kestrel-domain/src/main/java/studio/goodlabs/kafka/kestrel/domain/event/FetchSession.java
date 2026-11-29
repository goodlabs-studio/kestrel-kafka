// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

/**
 * The fetch session (KIP-227) a Fetch request carried, read from the request and never inferred
 * (ADR-0006). Fetch sessions exist from Fetch version 7; an older Fetch, and any request that is
 * not a Fetch, has none, which is an absent {@code FetchSession} on the event and not a session of
 * zeros.
 *
 * <p>An initial request has id 0 and epoch 0, and a request that does not use sessions has epoch
 * -1: both are carried values and are reported as they are.
 */
public record FetchSession(int sessionId, int sessionEpoch, int forgottenPartitions) {

    public FetchSession {
        if (forgottenPartitions < 0) {
            throw new IllegalArgumentException("forgottenPartitions must be non-negative: " + forgottenPartitions);
        }
    }
}
