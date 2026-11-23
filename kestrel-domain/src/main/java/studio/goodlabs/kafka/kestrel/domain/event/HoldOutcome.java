package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;

/**
 * The established terminal outcome of one hold (ADR-0015 section 3a): which hold, for which request, how it ended
 * and why. A release returns it, and a repeated release returns the same one (a release after a discard returns the
 * discard and processes nothing); it is never an error.
 */
public record HoldOutcome(HoldId hold, RequestId request, HoldState state, HoldCause cause) {

    public HoldOutcome {
        Objects.requireNonNull(hold, "hold");
        Objects.requireNonNull(request, "request");
        checkResolution(state, cause);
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
