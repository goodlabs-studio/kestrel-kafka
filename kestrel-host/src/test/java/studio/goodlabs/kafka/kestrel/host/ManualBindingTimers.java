// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import java.util.Comparator;
import java.util.PriorityQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A scheduler for the binding session that fires a task only when the test advances its clock past the task's time, earliest first and, at one
 * instant, first armed first. A test therefore chooses the order of a timer and a message instead of racing them (docs/development/test-determinism.md);
 * nothing sleeps. Safe to arm from the session's lane while a test advances it.
 */
public final class ManualBindingTimers implements BindingTimers {
    private record Task(long due, long seq, Runnable run, boolean[] cancelled) {}

    private final PriorityQueue<Task> queue = new PriorityQueue<>(Comparator.<Task>comparingLong(Task::due).thenComparingLong(Task::seq));
    private final AtomicLong sequence = new AtomicLong();
    private long now;

    @Override public synchronized long nowMillis() { return now; }

    @Override public synchronized Cancellable schedule(long delayMillis, Runnable task) {
        var cancelled = new boolean[1];
        queue.add(new Task(now + delayMillis, sequence.incrementAndGet(), task, cancelled));
        return () -> { synchronized (ManualBindingTimers.this) { cancelled[0] = true; } };
    }

    /** Moves the clock forward by {@code millis}, firing, in order, every task that falls due. A task runs outside this object's lock. */
    public void advance(long millis) {
        long target;
        synchronized (this) { target = now + millis; }
        while (true) {
            Task task;
            synchronized (this) {
                task = queue.peek();
                if (task == null || task.due() > target) { now = target; return; }
                queue.poll();
                if (task.cancelled()[0]) continue;
                now = Math.max(now, task.due());
            }
            task.run().run();
        }
    }

    /** Tasks armed and neither fired nor cancelled. */
    public synchronized long pending() { return queue.stream().filter(t -> !t.cancelled()[0]).count(); }
}
