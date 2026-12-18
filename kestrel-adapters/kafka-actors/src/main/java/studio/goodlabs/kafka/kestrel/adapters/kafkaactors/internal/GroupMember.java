// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

/**
 * One classic consumer-group member. The Kafka consumer is not thread-safe, so a single poll thread owns it from subscription
 * to close; the control lane only reads what that thread recorded, under this object's lock. Polling continues until the
 * member is closed, as the plan declares group members do. Everything recorded is the client's own observation: its received
 * records, the assignment it holds, the revocation callbacks it was given and the errors it met.
 */
final class GroupMember implements AutoCloseable {
    private final String id;
    private final String topic;
    private final MemberConsumer consumer;
    private final Thread thread;
    private final List<String> values = new ArrayList<>();
    private final List<String> errors = new ArrayList<>();
    private final List<Fault> faults = new ArrayList<>();
    // Work that must run on the poll thread, which alone may touch the consumer.
    private final ConcurrentLinkedQueue<FutureTask<?>> tasks = new ConcurrentLinkedQueue<>();
    private static final int DEFAULT_MAX_FAULTS = 4096;
    private final int maxFaults;
    private final java.util.function.LongSupplier clock;
    // Set when a fault could not be retained. Evidence that was dropped can never support a verdict, so reading it back fails.
    private boolean evidenceLost;

    /** An error the client surfaced: its class, and the Kafka error and retriability when it maps to one. */
    record Fault(String message, OptionalInt code, Optional<Boolean> retriable) {}
    private final List<List<Integer>> revocations = new ArrayList<>();
    private List<Integer> assigned = List.of();
    private volatile boolean closing;
    private Throwable fatal;

    GroupMember(String id, String topic, MemberConsumer consumer) { this(id, topic, consumer, DEFAULT_MAX_FAULTS); }

    GroupMember(String id, String topic, MemberConsumer consumer, int maxFaults) { this(id, topic, consumer, maxFaults, System::nanoTime); }

    /** {@code clock} is the time the commit deadline is judged against; a test supplies one it controls. */
    GroupMember(String id, String topic, MemberConsumer consumer, int maxFaults, java.util.function.LongSupplier clock) {
        this.clock = clock;
        this.maxFaults = maxFaults;
        this.id = id;
        this.topic = topic;
        this.consumer = consumer;
        this.thread = new Thread(this::run, "kestrel-member-" + id);
        this.thread.setDaemon(true);
    }

    void start() {
        consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                if (partitions.isEmpty()) return;
                synchronized (GroupMember.this) {
                    revocations.add(partitions.stream().map(TopicPartition::partition).sorted().toList());
                    GroupMember.this.notifyAll();
                }
            }
            @Override public void onPartitionsAssigned(Collection<TopicPartition> partitions) { /* the assignment is read after each poll */ }
        });
        thread.start();
    }

    private void run() {
        try {
            while (!closing) {
                try {
                    // A task already queued is run before this thread blocks in poll: the nudge below is only for a thread that is inside it.
                    if (enterPoll()) {
                        boolean consumed = false;
                        try { take(consumer.poll(Duration.ofMillis(100))); }
                        catch (WakeupException wake) { consumed = true; if (closing) break; }
                        finally {
                            // On every way out of poll: a nudge that was not consumed by it (it returned on its own, or failed for another
                            // reason) is still pending, and would be met by the commit that follows (after its request was sent), which would
                            // then be sent again. It is consumed here, on a poll that cannot block.
                            if (leavePoll() && !consumed) drainWakeup();
                        }
                    }
                } catch (org.apache.kafka.common.KafkaException failure) {
                    record(failure);
                    Thread.sleep(50); // a persistent error is observed, not spun on
                }
                for (var task = tasks.poll(); task != null; task = tasks.poll()) task.run();
                var now = new TreeSet<Integer>();
                for (var p : consumer.assignment()) now.add(p.partition());
                synchronized (this) { assigned = List.copyOf(now); notifyAll(); }
            }
        } catch (Throwable unexpected) {
            failed(unexpected);
        }
    }

    private void take(org.apache.kafka.clients.consumer.ConsumerRecords<byte[], byte[]> records) {
        for (var record : records) {
            var decoded = new String(record.value(), StandardCharsets.UTF_8);
            synchronized (this) { values.add(decoded); notifyAll(); }
        }
    }

    private void drainWakeup() {
        try { take(consumer.poll(Duration.ZERO)); }
        catch (WakeupException consumedNow) { /* the pending wake-up, now gone */ }
        catch (org.apache.kafka.common.KafkaException failure) { record(failure); }
    }

    private final Object pollLock = new Object();
    private boolean polling;
    private boolean nudged;

    /** Marks the thread as inside poll; false when a task is already waiting, so the thread runs it instead of blocking. */
    private boolean enterPoll() {
        synchronized (pollLock) {
            if (!tasks.isEmpty()) return false;
            polling = true;
            nudged = false;
            return true;
        }
    }

    /** Marks the thread as outside poll; true when it was nudged while inside. */
    private boolean leavePoll() {
        synchronized (pollLock) {
            polling = false;
            boolean was = nudged;
            nudged = false;
            return was;
        }
    }

    /** Wakes the thread if (and only if) it is inside poll, so no wake-up is ever left for the blocking call of the task it is about to run. */
    private void nudge() {
        synchronized (pollLock) {
            if (!polling || nudged) return; // one wake-up per polling interval: a second would outlive the poll that consumed the first
            nudged = true;
            consumer.wakeup();
        }
    }

    void record(org.apache.kafka.common.KafkaException failure) {
        synchronized (this) {
            if (faults.size() >= maxFaults) evidenceLost = true;
            else {
                errors.add(failure.getClass().getName());
                var api = failure instanceof org.apache.kafka.common.errors.ApiException;
                var mapped = api ? org.apache.kafka.common.protocol.Errors.forException(failure) : null;
                boolean known = mapped != null && mapped != org.apache.kafka.common.protocol.Errors.UNKNOWN_SERVER_ERROR
                        && mapped != org.apache.kafka.common.protocol.Errors.NONE;
                faults.add(new Fault(failure.getClass().getName(), known ? OptionalInt.of(mapped.code()) : OptionalInt.empty(),
                        known ? Optional.of(failure instanceof org.apache.kafka.common.errors.RetriableException) : Optional.empty()));
            }
            notifyAll();
        }
    }

    /** Test seam: told, once the gate has accepted an abandonment, whether an admitted attempt was still outstanding. */
    volatile java.util.function.Consumer<Boolean> onAbandoned;

    private static final long COMMIT_SETTLE_NANOS = TimeUnit.SECONDS.toNanos(5);

    /** Commit the positions this member actually consumed, on its own poll thread; a failed commit is also an observed error. */
    void commit(long timeoutMillis) throws Exception {
        commit(clock.getAsLong() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis), COMMIT_SETTLE_NANOS);
    }

    /**
     * The commit against one absolute {@code deadlineNanos}, which is the behavioural deadline: it covers queueing, wake-up handling,
     * every attempt and completion. No attempt is admitted once it has passed, each attempt is given only the time that remains, and a
     * commit that completes after it is a failure, never a success.
     *
     * <p>{@code settleNanos} is a separate cleanup allowance and never extends that window. When the caller gives up (the deadline
     * passes, or it is interrupted) the operation is abandoned through the {@link AttemptGate}: if no attempt had been admitted none ever
     * will be; if one had, it cannot be undone, so the caller waits up to {@code settleNanos} for it to settle, and if it does not the
     * failure says its effect is unresolved. A commit abandoned in either way is never reported as having succeeded.
     */
    void commit(long deadlineNanos, long settleNanos) throws Exception {
        var gate = new AttemptGate();
        var ended = new java.util.concurrent.CountDownLatch(1); // the worker's loop has returned: no attempt is outstanding
        var task = new FutureTask<Long>(() -> {
            try { while (true) {
                if (!gate.admit()) throw new java.util.concurrent.CancellationException("the commit was abandoned before it was attempted");
                try {
                    long left = deadlineNanos - clock.getAsLong();
                    if (left <= 0) throw new java.util.concurrent.TimeoutException("the commit deadline passed before the commit could be attempted");
                    consumer.commitSync(Duration.ofNanos(left));
                    return clock.getAsLong(); // when the commit completed, recorded by the thread that completed it
                }
                catch (WakeupException ours) {
                    // The wake-up that brought the poll thread to this task is consumed by whichever blocking call comes next. When the
                    // thread was not inside poll, that call is this commit. It is not the commit's outcome, so it is neither recorded as
                    // an observed error nor allowed to fail the commit; only a stop request (which is ours as well) ends the attempt.
                    if (closing) throw ours;
                }
                catch (org.apache.kafka.common.KafkaException failure) { record(failure); throw failure; }
                finally { gate.finish(); }
            } } finally { ended.countDown(); }
        });
        tasks.add(task);
        nudge();
        Exception gaveUp;
        try {
            long completedAt = task.get(Math.max(0L, deadlineNanos - clock.getAsLong()), TimeUnit.NANOSECONDS);
            // Judged by when the commit completed, never by when this thread happened to be scheduled to collect the result.
            if (completedAt > deadlineNanos) {
                throw new java.util.concurrent.TimeoutException("the commit of member " + id + " completed after its deadline; its effect may have been applied");
            }
            return;
        }
        catch (ExecutionException failure) { throw failure.getCause() instanceof Exception e ? e : failure; }
        catch (java.util.concurrent.TimeoutException | InterruptedException late) { gaveUp = late; }

        // Abandoned. A commit that was not taken up must not stay queued, and no further attempt may be admitted. The poll thread is not
        // interrupted: that would abort whatever it is doing as an error of the client.
        tasks.remove(task);
        boolean unresolved = gate.abandon();
        var observer = onAbandoned;
        if (observer != null) observer.accept(unresolved);
        task.cancel(false);
        if (unresolved) awaitSettled(ended, settleNanos, gaveUp);
        throw gaveUp;
    }

    /** Wait for the admitted attempt of an abandoned commit to settle, within the cleanup allowance and whatever interruption occurs. */
    private void awaitSettled(java.util.concurrent.CountDownLatch ended, long settleNanos, Exception gaveUp) {
        long end = System.nanoTime() + settleNanos;
        boolean interrupted = false;
        try {
            while (ended.getCount() > 0) {
                long left = end - System.nanoTime();
                if (left <= 0) {
                    var unresolved = new IllegalStateException("group member " + id
                            + " had a commit attempt that had not settled by its cleanup deadline: its effect is unresolved", gaveUp);
                    failed(unresolved);
                    throw unresolved;
                }
                try { ended.await(left, TimeUnit.NANOSECONDS); }
                catch (InterruptedException e) { interrupted = true; }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private void requireEvidence() {
        if (evidenceLost) throw new IllegalStateException("group member " + id + " surfaced more than " + maxFaults
                + " errors: the evidence was not retained, so no verdict can rest on it");
    }

    private void check() {
        requireEvidence();
        if (fatal != null) throw new IllegalStateException("group member " + id + " failed: " + fatal, fatal);
    }

    /** Wait until {@code condition} holds, or fail at the deadline; the wait is for an observed state, never a sleep. */
    synchronized void await(java.util.function.BooleanSupplier condition, long timeoutMillis, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!condition.getAsBoolean()) {
            check();
            long left = deadline - System.nanoTime();
            if (left <= 0) throw new IllegalStateException("group member " + id + " did not reach " + what + " before its deadline");
            TimeUnit.NANOSECONDS.timedWait(this, left);
        }
        check();
    }

    /**
     * Wait until {@code condition} holds or the deadline passes, and say which: the caller reports what was observed either way, because
     * whether the observation was what the experiment required is the definition's judgment, not the performer's. A member that failed still raises.
     */
    synchronized boolean awaitOrDeadline(java.util.function.BooleanSupplier condition, long timeoutMillis) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!condition.getAsBoolean()) {
            check();
            long left = deadline - System.nanoTime();
            if (left <= 0) return false;
            TimeUnit.NANOSECONDS.timedWait(this, left);
        }
        check();
        return true;
    }

    synchronized List<Integer> assignment() { return assigned; }
    synchronized List<String> received() { return List.copyOf(values); }
    synchronized List<String> errorsSoFar() { requireEvidence(); return List.copyOf(errors); }
    synchronized List<Fault> faultsSoFar() { requireEvidence(); return List.copyOf(faults); }
    synchronized List<List<Integer>> revocationsSoFar() { return List.copyOf(revocations); }

    /** Leave the group explicitly (the consumer's close sends LeaveGroup) and release the client, within a fresh two-second budget. */
    @Override public void close() { close(System.nanoTime() + TimeUnit.SECONDS.toNanos(2)); }

    /** Signal the poll thread to stop without waiting for it, so several members can wind down in parallel. */
    void requestStop() {
        closing = true;
        consumer.wakeup();
    }

    private boolean consumerClosed;

    /**
     * Stop the poll thread and close the consumer, both against the absolute {@code deadlineNanos} the caller shares with its other
     * cleanup. An interruption does not abandon the cleanup: any flag already set is cleared for the duration, interruptions met while
     * waiting are remembered, and the flag is restored afterwards. If the poll thread has not stopped by the deadline the consumer is
     * left untouched (it is not thread-safe, and its owner is still running) and this fails; the member stays the caller's to retry.
     */
    void close(long deadlineNanos) {
        requestStop();
        boolean interrupted = Thread.interrupted();
        try {
            while (thread.isAlive()) {
                long left = deadlineNanos - System.nanoTime();
                if (left <= 0) break;
                try { TimeUnit.NANOSECONDS.timedJoin(thread, left); }
                catch (InterruptedException e) { interrupted = true; }
            }
            if (thread.isAlive()) throw new IllegalStateException("group member " + id + " did not stop");
            if (!consumerClosed) {
                long left = deadlineNanos - System.nanoTime();
                // An exhausted budget leaves no time to wait for a graceful leave; it never grants a fresh minimum.
                consumer.close(left > 0 ? Duration.ofNanos(left) : Duration.ZERO);
                consumerClosed = true;
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    /**
     * Close every member in {@code owned} against one shared deadline: all are signalled to stop first, then each is closed. A member
     * is removed from {@code owned} only once it has closed; the failures of the others are returned and those members stay owned.
     */
    static List<RuntimeException> closeAll(Map<String, GroupMember> owned, long deadlineNanos) {
        owned.values().forEach(GroupMember::requestStop);
        var failures = new ArrayList<RuntimeException>();
        for (var entry : new ArrayList<>(owned.entrySet())) {
            try {
                entry.getValue().close(deadlineNanos);
                owned.remove(entry.getKey());
            } catch (RuntimeException failure) {
                failures.add(failure);
            }
        }
        return failures;
    }

    /**
     * The final integrity check of a member that completed normally, valid once its worker has stopped (so no observation can race it):
     * the evidence must have been retained in full and the poll thread must not have failed.
     */
    synchronized void verifyTerminal() {
        requireEvidence();
        if (fatal != null) throw new IllegalStateException("group member " + id + " failed: " + fatal, fatal);
    }

    /** Record that the poll thread failed unexpectedly. */
    void failed(Throwable unexpected) {
        synchronized (this) { fatal = unexpected; notifyAll(); }
    }
}
