// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

/**
 * One operation that must outlive the action that started it (a withheld response, an outstanding group request). The session owns
 * it from {@link #start()} until its thread has actually terminated, and not merely until its result is read: an await that times out
 * leaves it tracked, and cleanup {@link #cancel() cancels} it, which interrupts the thread and runs the {@code unblock} hook (closing
 * the socket the thread is blocked on, since a blocking socket read ignores interruption), then {@link #terminate(long) joins} it
 * against a shared deadline. A worker that does not stop is a failure, never a silent leak.
 */
final class AsyncOperation<T> implements OperationRegistry.Managed {
    private final String owner;
    private final FutureTask<T> task;
    private final Thread thread;
    private final Runnable unblock;

    AsyncOperation(String owner, String name, Callable<T> work, Runnable unblock) {
        this.owner = owner;
        this.task = new FutureTask<>(work);
        this.thread = new Thread(task, name);
        this.thread.setDaemon(true);
        this.unblock = unblock;
    }

    @Override public String owner() { return owner; }

    AsyncOperation<T> start() {
        thread.start();
        return this;
    }

    /**
     * The result, within one absolute deadline of {@code timeoutMillis} from now that covers both the wait for the result and the join
     * of the worker thread. A timeout leaves the operation running and tracked; a completed or failed operation is joined so its thread
     * has terminated before the caller stops tracking it.
     */
    T await(long timeoutMillis) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        try {
            T result = task.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            joinTerminated(deadline);
            return result;
        } catch (ExecutionException failure) {
            joinTerminated(deadline);
            throw failure.getCause() instanceof Exception e ? e : failure;
        }
    }

    private void joinTerminated(long deadline) throws InterruptedException {
        // One consistent meaning for an expired deadline: no allowance is added. A worker that has not ended by then is reported, and the
        // caller keeps ownership of it for cleanup.
        long left = deadline - System.nanoTime();
        if (left > 0) TimeUnit.NANOSECONDS.timedJoin(thread, left);
        if (thread.isAlive()) throw new IllegalStateException("outstanding operation " + thread.getName() + " had not terminated by its deadline");
    }

    /** Whether the worker thread has been started; an operation that has not may still be registered and then abandoned safely. */
    boolean started() { return thread.getState() != Thread.State.NEW; }

    @Override public boolean terminated() { return !thread.isAlive(); }

    /** Cancel the task, interrupt its thread and unblock whatever resource it waits on; idempotent. */
    @Override public void cancel() {
        task.cancel(true);
        unblock.run();
    }

    /**
     * Wait for the thread to end, until the absolute {@code deadlineNanos} ({@link System#nanoTime()} basis). Returns whether it
     * terminated; an interruption is remembered and restored after the join so that cleanup still completes.
     */
    @Override public boolean terminate(long deadlineNanos) {
        boolean interrupted = false;
        try {
            while (thread.isAlive()) {
                long left = deadlineNanos - System.nanoTime();
                if (left <= 0) break;
                try { TimeUnit.NANOSECONDS.timedJoin(thread, left); }
                catch (InterruptedException e) { interrupted = true; }
            }
            return !thread.isAlive();
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    @Override public String name() { return thread.getName(); }
}
