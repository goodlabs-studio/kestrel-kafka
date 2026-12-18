// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

/**
 * A member of a consumer group in a team's application: the Kafka consumer is not thread-safe, so one thread owns it from its subscription to its close and keeps polling (a
 * member that does not poll leaves the group), and everything the application wants to know about the member is what that thread recorded: the values it received, the
 * partitions it holds, the partitions it was told to give up and the errors it met. A commit is a task the polling thread runs.
 */
final class GroupMemberClient implements AutoCloseable {
    private final KafkaConsumer<byte[], byte[]> consumer;
    private final Thread thread;
    private final List<String> values = new ArrayList<>();
    private final List<String> errors = new ArrayList<>();
    private final List<List<Integer>> revocations = new ArrayList<>();
    private final ConcurrentLinkedQueue<FutureTask<?>> tasks = new ConcurrentLinkedQueue<>();
    private List<Integer> assigned = List.of();
    private volatile boolean closing;
    private Throwable fatal;

    GroupMemberClient(String actor, String topic, KafkaConsumer<byte[], byte[]> consumer) {
        this.consumer = consumer;
        this.thread = new Thread(this::run, "group-member-" + actor);
        this.thread.setDaemon(true);
        consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                if (partitions.isEmpty()) return;
                synchronized (GroupMemberClient.this) {
                    revocations.add(partitions.stream().map(TopicPartition::partition).sorted().toList());
                    GroupMemberClient.this.notifyAll();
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
                        synchronized (this) { values.add(new String(record.value(), StandardCharsets.UTF_8)); notifyAll(); }
                    }
                } catch (WakeupException wake) {
                    if (closing) break;
                } catch (KafkaException failure) {
                    synchronized (this) { errors.add(failure.getClass().getName()); notifyAll(); }
                }
                for (var task = tasks.poll(); task != null; task = tasks.poll()) task.run();
                var now = new TreeSet<Integer>();
                for (var partition : consumer.assignment()) now.add(partition.partition());
                synchronized (this) { assigned = List.copyOf(now); notifyAll(); }
            }
        } catch (Throwable unexpected) {
            synchronized (this) { fatal = unexpected; notifyAll(); }
        }
    }

    /** Waits until the condition holds or the deadline passes, and says which: what the member did observe is reported either way. A member that failed raises. */
    synchronized boolean awaitOrDeadline(BooleanSupplier condition, long timeoutMillis) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!condition.getAsBoolean()) {
            if (fatal != null) throw new IllegalStateException("the group member failed: " + fatal, fatal);
            long left = deadline - System.nanoTime();
            if (left <= 0) return false;
            TimeUnit.NANOSECONDS.timedWait(this, Math.min(left, TimeUnit.MILLISECONDS.toNanos(50)));
        }
        return true;
    }

    synchronized List<Integer> assignment() { return assigned; }

    synchronized List<String> received() { return List.copyOf(values); }

    synchronized List<String> errorsSoFar() { return List.copyOf(errors); }

    synchronized List<List<Integer>> revocationsSoFar() { return List.copyOf(revocations); }

    /** Commits the positions the member consumed, on the polling thread; a commit that fails is the failure of this call. */
    void commit(long timeoutMillis) throws Exception {
        var task = new FutureTask<Void>(() -> { consumer.commitSync(Duration.ofMillis(timeoutMillis)); return null; });
        tasks.add(task); // the polling thread takes it up within one poll interval
        try {
            task.get(timeoutMillis + 5_000, TimeUnit.MILLISECONDS);
        } catch (ExecutionException failure) {
            throw failure.getCause() instanceof Exception e ? e : failure;
        }
    }

    /** Leaves the group (closing the consumer sends LeaveGroup) and stops the thread. */
    @Override public void close() {
        closing = true;
        consumer.wakeup();
        try { thread.join(10_000); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        consumer.close(Duration.ofSeconds(10));
    }
}
