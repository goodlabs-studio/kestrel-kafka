// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;
import java.util.Optional;

/**
 * A wait that could only succeed while the run was live found the run over. It is not a verdict and not a failure of the
 * wait: the run's own result, when it has ended, is on {@link #result()} and from {@link Run#await}.
 */
public final class RunEndedException extends IllegalStateException {
    private static final long serialVersionUID = 1L;
    private final transient AwaitResult awaited;

    RunEndedException(String before, AwaitResult awaited) {
        super("the run ended before " + before + " (" + awaited.kind() + ")");
        this.awaited = Objects.requireNonNull(awaited);
    }

    /** {@link AwaitResult.Kind#TERMINAL_FIRST} or {@link AwaitResult.Kind#CANCELLED}. */
    public AwaitResult.Kind kind() { return awaited.kind(); }

    /** The run's result, when it had ended by then; empty when cancellation was only requested. */
    public Optional<RunHandle.Result<?>> result() { return awaited.terminal(); }
}
