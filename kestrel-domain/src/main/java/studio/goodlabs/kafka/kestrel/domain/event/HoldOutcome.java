// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;
import java.util.Optional;

/**
 * The established terminal outcome of one hold (ADR-0015 section 3a): which hold, for which request, how it ended
 * and why. A release returns it, and a repeated release returns the same one (a release after a discard returns the
 * discard and processes nothing); it is never an error. {@code delivery} is present only for a response that was
 * retained across the peer's close and released: what became of the write attempt (a claim about the backend's socket,
 * never receipt). {@code RELEASED} says the response left the hold, and never that it was delivered.
 */
public record HoldOutcome(HoldId hold, RequestId request, HoldState state, HoldCause cause, Optional<ResponseDelivery> delivery) {

    public HoldOutcome {
        Objects.requireNonNull(hold, "hold");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(delivery, "delivery");
        checkResolution(state, cause);
        if (delivery.isPresent() && state != HoldState.RELEASED) {
            throw new IllegalArgumentException("only a released response was written to: a discard has no delivery");
        }
    }

    /** An outcome of a hold that was not retained across a peer close: nothing is claimed about a write. */
    public HoldOutcome(HoldId hold, RequestId request, HoldState state, HoldCause cause) {
        this(hold, request, state, cause, Optional.empty());
    }

    /** A release is requested or its bound expired; a discard is only ever a lost connection or a closed session. */
    static void checkResolution(HoldState state, HoldCause cause) {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(cause, "cause");
        boolean released = state == HoldState.RELEASED;
        if (released != (cause == HoldCause.RELEASE_REQUESTED || cause == HoldCause.BOUND_EXPIRED)) {
            throw new IllegalArgumentException("a hold " + state + " by " + cause
                    + " is not a resolution: a release is requested, and a discard is a lost connection or a closed session");
        }
    }
}
