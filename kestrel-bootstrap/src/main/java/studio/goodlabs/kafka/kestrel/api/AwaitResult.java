// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;
import java.util.Optional;

/**
 * How a bounded wait on a run ended. It is never a verdict: only {@link RunHandle.Result#scenario()} says how the run did,
 * and a wait that times out says nothing about the run, which keeps executing.
 *
 * @param kind why the wait returned
 * @param observedSequence the sequence of the last event the run had recorded when the wait returned (0: none yet)
 * @param terminal the run's result when it had ended by then, whatever the kind
 */
public record AwaitResult(Kind kind, long observedSequence, Optional<RunHandle.Result<?>> terminal) {
    /** Why a wait returned. */
    public enum Kind {
        /** The condition holds. */
        SATISFIED,
        /** The run ended before the condition held, so it never will; {@link AwaitResult#terminal()} carries the result. */
        TERMINAL_FIRST,
        /** Cancellation of the run was requested (or the run ended {@code Cancelled}) before the condition held. */
        CANCELLED,
        /** The bound elapsed first. Not cancellation, and no statement about the run. */
        TIMED_OUT
    }

    public AwaitResult {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(terminal, "terminal");
    }
}
