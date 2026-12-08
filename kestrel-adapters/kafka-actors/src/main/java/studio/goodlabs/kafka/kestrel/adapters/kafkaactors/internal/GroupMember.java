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
import java.util.Optional;
import java.util.OptionalInt;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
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
    private final KafkaConsumer<byte[], byte[]> consumer;
    private final Thread thread;
    private final List<String> values = new ArrayList<>();
    private final List<String> errors = new ArrayList<>();
    private final List<Fault> faults = new ArrayList<>();
    // Work that must run on the poll thread, which alone may touch the consumer.
    private final ConcurrentLinkedQueue<FutureTask<Void>> tasks = new ConcurrentLinkedQueue<>();
    private static final int MAX_FAULTS = 4096;

    /** An error the client surfaced: its class, and the Kafka error and retriability when it maps to one. */
    record Fault(String message, OptionalInt code, Optional<Boolean> retriable) {}
    private final List<List<Integer>> revocations = new ArrayList<>();
    private List<Integer> assigned = List.of();
    private volatile boolean closing;
    private Throwable fatal;

    GroupMember(String id, String topic, KafkaConsumer<byte[], byte[]> consumer) {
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
                    for (var record : consumer.poll(Duration.ofMillis(100))) {
                        var decoded = new String(record.value(), StandardCharsets.UTF_8);
                        synchronized (this) { values.add(decoded); notifyAll(); }
                    }
                } catch (WakeupException wake) {
                    if (closing) break;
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
            synchronized (this) { fatal = unexpected; notifyAll(); }
        }
    }

    private void record(org.apache.kafka.common.KafkaException failure) {
        synchronized (this) {
            if (faults.size() < MAX_FAULTS) {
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

    /** Commit the positions this member actually consumed, on its own poll thread; a failed commit is also an observed error. */
    void commit(long timeoutMillis) throws Exception {
        var task = new FutureTask<Void>(() -> {
            try { consumer.commitSync(Duration.ofMillis(timeoutMillis)); }
            catch (org.apache.kafka.common.KafkaException failure) { record(failure); throw failure; }
            return null;
        });
        tasks.add(task);
        consumer.wakeup();
        try { task.get(timeoutMillis + 5_000, TimeUnit.MILLISECONDS); }
        catch (ExecutionException failure) { throw failure.getCause() instanceof Exception e ? e : failure; }
    }

    private void check() {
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

    synchronized List<Integer> assignment() { return assigned; }
    synchronized List<String> received() { return List.copyOf(values); }
    synchronized List<String> errorsSoFar() { return List.copyOf(errors); }
    synchronized List<Fault> faultsSoFar() { return List.copyOf(faults); }
    synchronized List<List<Integer>> revocationsSoFar() { return List.copyOf(revocations); }

    /** Leave the group explicitly (the consumer's close sends LeaveGroup) and release the client. */
    @Override public void close() {
        closing = true;
        consumer.wakeup();
        boolean interrupted = Thread.interrupted();
        try {
            thread.join(5_000);
            if (thread.isAlive()) throw new IllegalStateException("group member " + id + " did not stop");
            consumer.close(Duration.ofSeconds(2));
        } catch (InterruptedException e) {
            interrupted = true;
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
