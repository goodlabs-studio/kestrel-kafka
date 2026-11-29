// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

/**
 * How a hold ended (ADR-0015 section 3a): the one terminal state it reaches.
 *
 * <p>For a request held before apply, {@link #RELEASED} means processing resumed, which is not the same as the
 * request having taken effect, and {@link #DISCARDED} means it was dropped without ever being processed. For a
 * response withheld after its request was processed, {@link #RELEASED} means the response was written and
 * {@link #DISCARDED} that it was dropped; the effect of the request already happened and is never undone.
 */
public enum HoldState {
    RELEASED,
    DISCARDED
}
