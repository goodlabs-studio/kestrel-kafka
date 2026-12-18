// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;

/**
 * The one handle over an owned run, whoever drives it: a {@link RunHandle} that KESTREL drives to the end, or an
 * {@link ExternalRun} whose control lane the consumer drives. Everything a consumer does to wait for a run is here and bounded,
 * so no consumer owns a wait loop.
 *
 * <p><b>Waiting.</b> Every wait takes a positive bound. A timeout is not cancellation and does not affect the run, and a wait
 * never acquires a resource. {@link #awaitCondition} waits on facts the run recorded in its event sequence
 * ({@link RunEvent}); when the run ends, or cancellation is requested, before the condition holds, it returns at once saying
 * so ({@link AwaitResult.Kind#TERMINAL_FIRST}, {@link AwaitResult.Kind#CANCELLED}) and never waits out the bound. When a
 * condition and the end of the run both hold, the one the run recorded first decides, deterministically, because every wait
 * reads the same record.
 *
 * <p><b>Cancellation.</b> {@link #cancel()} never rewrites a result the run already recorded.
 */
public sealed interface Run<R extends WorkloadObservations> extends AutoCloseable permits RunHandle, ExternalRun {
    /** Definition and execution identity; remains readable after cleanup and close. */
    /** The run's lifecycle, the same on every handle: {@code CREATED}, {@code RUNNING}, then {@code TERMINAL}, once and forward only. It is the
     * state of the run, not of any claim made about it: {@link ExternalRun#state()} is the control lane's own view (endpoints, arrivals,
     * resumes, completion) and keeps its name. Non-blocking. */
    RunHandle.State lifecycle();

    RunProvenance provenance();

    /** What became of each step so far; once the run is terminal it is the final, frozen record. */
    List<StepResult> steps();

    /** The terminal result, or empty while the run executes. Non-blocking. */
    Optional<RunHandle.Result<R>> outcome();

    /**
     * Blocks until the run is terminal or the bound elapses. The bound is a wait, not a deadline for the run.
     *
     * @throws IllegalArgumentException if {@code bound} is zero or negative
     * @throws TimeoutException if the run is not terminal within {@code bound}; the run keeps executing
     */
    RunHandle.Result<R> await(Duration bound) throws InterruptedException, TimeoutException;

    /**
     * Waits for {@code condition} to hold, the run to end or be cancelled, or the bound to elapse, whichever comes first.
     * The answer is not a verdict.
     *
     * @throws IllegalArgumentException if {@code bound} is zero or negative
     */
    AwaitResult awaitCondition(RunCondition condition, Duration bound) throws InterruptedException;

    /** The cursor over the run's own events, the same sequence a remote client streams. */
    RunEvents events();

    /** Requests cancellation and returns without waiting; it has no effect on a terminal run. */
    void cancel();

    /** Cancels the run and waits, bounded, for its cleanup. */
    @Override
    void close();
}
