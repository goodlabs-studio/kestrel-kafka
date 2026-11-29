// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.determinism;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.Executor;

/**
 * An executor that runs a task only when a test lets it, on the thread that lets it. It makes an interleaving a
 * decision of the test: "the delivery runs after the stall bound" is {@code advance} then {@code runAll}, not a sleep
 * that hopes the delivery thread was slow. It does not replace real concurrency where that is what is verified.
 */
public final class ManualExecutor implements Executor {

    private final Deque<Runnable> tasks = new ArrayDeque<>();
    private final int runawayLimit;

    public ManualExecutor() {
        this(100_000);
    }

    public ManualExecutor(int runawayLimit) {
        this.runawayLimit = runawayLimit;
    }

    @Override
    public synchronized void execute(Runnable task) {
        tasks.addLast(task);
    }

    public synchronized int pending() {
        return tasks.size();
    }

    /** Runs the oldest task; false if there was none. */
    public boolean runOne() {
        Runnable task;
        synchronized (this) {
            task = tasks.pollFirst();
        }
        if (task == null) {
            return false;
        }
        task.run();
        return true;
    }

    /** Runs tasks, including those they submit, until none is left. */
    public void runAll() {
        int ran = 0;
        while (runOne()) {
            if (++ran > runawayLimit) {
                throw new IllegalStateException("runaway execution: more than " + runawayLimit + " tasks in one drain");
            }
        }
    }

    public void assertIdle() {
        if (pending() != 0) {
            throw new AssertionError(pending() + " task(s) submitted and never run");
        }
    }
}
