// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport;

/**
 * A team's transactional producer: a native Kafka producer under a transactional id that begins a transaction, sends records inside it (one at a time, or queued and awaited), ends
 * it, resolves it with the budgets it is given, and settles it by aborting what it could not commit. It does what the plan's operations ask of it and holds no expectation: it reports
 * each record's acknowledgement and the outcome of each transition exactly as it saw them. The Go reference binding's {@code producertransaction.go} is its counterpart.
 *
 * <p>Everything is driven by the one thread that runs the plan; the acknowledgements of queued records arrive on the producer's own thread and are awaited by a later action.
 */
final class TransactionalProducerClient implements AutoCloseable {
    /** What one commit of a resolution did, as the client saw it: the final record it sent first (if any) and the commit it attempted. */
    record Resolution(boolean produced, String produceError, boolean commitAttempted, boolean committed, String commitError, long abortMillis) {}

    /** One record handed to the producer without waiting for its acknowledgement. */
    private record Queued(String topic, int partition, String key, String value, CompletableFuture<ClientOperationReport.Ack> answer) {}

    private final org.apache.kafka.clients.producer.Producer<byte[], byte[]> producer;
    private final List<Queued> queued = new ArrayList<>();
    private boolean identified;
    private boolean inTransaction;
    /** True after a CommitAttempt that left the transaction unresolved (refused or succeeded) until an abandon or close. */
    private boolean unresolved;

    TransactionalProducerClient(String bootstrap, String actor, String transactionalId, int transactionTimeoutMillis, long blockMillis) {
        var config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(CommonClientConfigs.CLIENT_ID_CONFIG, "consumer-client." + actor);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        if (transactionTimeoutMillis != 0) config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, transactionTimeoutMillis);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, 0);
        // the client's own commit, abort and identity calls take no deadline of their own: the longest operation the plan declares bounds how long one may block
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, blockMillis);
        this.producer = new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer());
    }

    /** A client over the producer it is given (the tests give one that fails to commit or does not complete an abort). */
    TransactionalProducerClient(org.apache.kafka.clients.producer.Producer<byte[], byte[]> producer) { this.producer = producer; }

    /** Establishes the transactional identity (once) and begins a transaction; the client's refusal is the exception. */
    void begin() {
        if (!identified) { producer.initTransactions(); identified = true; }
        producer.beginTransaction();
        inTransaction = true;
    }

    private static byte[] bytes(String value) { return value == null ? null : value.getBytes(StandardCharsets.UTF_8); }

    /** Sends one record inside the open transaction and waits for the broker's answer within the budget; a refusal is the acknowledgement's error, never a failure of the application. */
    ClientOperationReport.Ack send(String topic, int partition, String key, String value, long timeoutMillis) throws Exception {
        try {
            var metadata = producer.send(new ProducerRecord<>(topic, partition, bytes(key), bytes(value))).get(timeoutMillis, TimeUnit.MILLISECONDS);
            return new ClientOperationReport.Ack(metadata.topic(), metadata.partition(), metadata.offset(), key, value, "");
        } catch (ExecutionException failure) {
            if (!(failure.getCause() instanceof KafkaException) || failure.getCause() instanceof InterruptException) throw failure;
            return new ClientOperationReport.Ack(topic, partition, -1, key, value, String.valueOf(failure.getCause()));
        } catch (TimeoutException expired) {
            return new ClientOperationReport.Ack(topic, partition, -1, key, value, String.valueOf(expired));
        } catch (KafkaException refused) {
            if (refused instanceof InterruptException) throw refused;
            return new ClientOperationReport.Ack(topic, partition, -1, key, value, String.valueOf(refused));
        }
    }

    /** Hands one record to the producer and returns at once; its acknowledgement is reported by the {@link #await} that drains the queue. */
    void queue(String topic, int partition, String key, String value) {
        var answer = new CompletableFuture<ClientOperationReport.Ack>();
        queued.add(new Queued(topic, partition, key, value, answer));
        try {
            producer.send(new ProducerRecord<>(topic, partition, bytes(key), bytes(value)), (metadata, error) -> answer.complete(error != null
                    ? new ClientOperationReport.Ack(topic, partition, -1, key, value, error.getClass().getName())
                    : new ClientOperationReport.Ack(metadata.topic(), metadata.partition(), metadata.offset(), key, value, "")));
        } catch (KafkaException refused) {
            if (refused instanceof InterruptException) throw refused;
            answer.complete(new ClientOperationReport.Ack(topic, partition, -1, key, value, String.valueOf(refused)));
        }
    }

    /** The acknowledgements of every queued record, in the order they were queued, each as the broker answered it; a record not answered within the budget is a failure to answer, not an answer. */
    List<ClientOperationReport.Ack> await(long timeoutMillis) throws Exception {
        if (queued.isEmpty()) throw new IllegalStateException("no queued operations");
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        var acks = new ArrayList<ClientOperationReport.Ack>();
        for (var send : queued) acks.add(send.answer().get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS));
        queued.clear();
        return acks;
    }

    boolean drained() { return queued.isEmpty(); }

    /**
     * Ends the open transaction as asked. A retriable error is retried within the separate retry bound when there is one; the error the client last saw is the observation, empty when
     * the end completed, and it leaves the transaction unresolved for whoever settles it.
     */
    String end(boolean commit, long timeoutMillis, long retryMillis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(timeoutMillis, retryMillis));
        while (true) {
            try {
                if (commit) producer.commitTransaction(); else producer.abortTransaction();
                inTransaction = false;
                return "";
            } catch (RetriableException failure) {
                if (retryMillis == 0 || System.nanoTime() >= deadline) return String.valueOf(failure);
            } catch (KafkaException failure) {
                if (failure instanceof InterruptException) throw failure;
                return String.valueOf(failure);
            }
        }
    }

    /**
     * Resolves the open transaction within the budgets: an optional final record (waited for within its produce and retry budgets), then a commit that is retried, when the policy says so,
     * until its budget ends. A final record that failed prevents the commit attempt; a failed commit leaves the abort to the settlement.
     */
    Resolution resolve(String finalTopic, int finalPartition, String finalValue, long produceMillis, long retryMillis, long commitMillis, boolean retryCommit, long abortMillis) {
        boolean produced = finalValue != null;
        String produceError = "";
        if (produced) {
            try {
                producer.send(new ProducerRecord<>(finalTopic, finalPartition, null, bytes(finalValue))).get(produceMillis + retryMillis, TimeUnit.MILLISECONDS);
            } catch (ExecutionException failure) {
                produceError = failure.getCause().getClass().getName();
            } catch (TimeoutException | KafkaException failure) {
                if (failure instanceof InterruptException) throw (InterruptException) failure;
                produceError = failure.getClass().getName();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new InterruptException(interrupted);
            }
        }
        boolean attempted = produceError.isEmpty();
        boolean committed = false;
        String commitError = "";
        if (attempted) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(commitMillis);
            while (true) {
                try {
                    producer.commitTransaction();
                    committed = true;
                    commitError = "";
                    break;
                } catch (KafkaException failure) {
                    if (failure instanceof InterruptException) throw failure;
                    commitError = failure.getClass().getName();
                    if (retryCommit && failure instanceof RetriableException && System.nanoTime() < deadline) continue;
                    break;
                }
            }
        }
        if (committed) inTransaction = false;
        return new Resolution(produced, produceError, attempted, committed, commitError, abortMillis);
    }

    /**
     * Aborts the transaction a resolution did not commit within the abort budget the resolution was given; the error the client saw is the observation, empty when the abort completed.
     * The producer's own abort takes no deadline (it is bounded only by the producer-wide blocking limit, which is the plan's longest operation), so the abort runs on a thread of its own and
     * the settlement ends with the budget: an abort still running then is reported as one that did not complete in time (a {@code TimeoutException}), and the producer is not used again.
     */
    String settle(long budgetMillis) {
        var done = new java.util.concurrent.CompletableFuture<String>();
        var worker = new Thread(() -> {
            try { producer.abortTransaction(); done.complete(""); }
            catch (RuntimeException failure) { done.complete(failure.getClass().getName()); }
        }, "transactional-producer-abort");
        worker.setDaemon(true);
        worker.start();
        try {
            String error = done.get(budgetMillis, TimeUnit.MILLISECONDS);
            if (error.isEmpty()) inTransaction = false;
            return error;
        } catch (TimeoutException expired) {
            return org.apache.kafka.common.errors.TimeoutException.class.getName();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new InterruptException(interrupted);
        } catch (ExecutionException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /**
     * A fresh producer under the transactional identity of an original that did not commit: it begins, sends its one record and commits. A refusal is an exception, which is the
     * application failing to recover and never a claim it makes.
     */
    static void recover(TransactionalProducerClient fresh, String topic, int partition, String value, long timeoutMillis) throws Exception {
        fresh.begin();
        fresh.producer.send(new ProducerRecord<>(topic, partition, null, bytes(value))).get(timeoutMillis, TimeUnit.MILLISECONDS);
        fresh.producer.commitTransaction();
        fresh.inTransaction = false;
    }

    /**
     * One ProduceAttempt inside an open transaction: sends the record (key and partition as supplied) and reports what the client saw. A non-zero retry bound resends until the
     * record is acknowledged or the bound expires; only the final success is reported when the bound is used.
     */
    ProducerOutcomeReport.Attempt attempt(String actor, studio.goodlabs.kafka.kestrel.domain.identity.ActionId action, String topic, int partition, String key, String value, long timeoutMillis, long retryMillis) throws Exception {
        if (!inTransaction) throw new IllegalStateException("ProduceAttempt needs an open transaction");
        if (retryMillis != 0) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(retryMillis);
            while (true) {
                try {
                    producer.send(new ProducerRecord<>(topic, partition, bytes(key), bytes(value))).get(Math.max(1, timeoutMillis), TimeUnit.MILLISECONDS);
                    return new ProducerOutcomeReport.Attempt(actor, action, topic, partition, true, "", java.util.OptionalInt.empty(), false);
                } catch (ExecutionException failure) {
                    if (!(failure.getCause() instanceof KafkaException) || failure.getCause() instanceof InterruptException) throw failure;
                    if (System.nanoTime() >= deadline) throw failure;
                } catch (KafkaException failure) {
                    if (failure instanceof InterruptException) throw failure;
                    if (System.nanoTime() >= deadline) throw failure;
                }
                TimeUnit.MILLISECONDS.sleep(200);
            }
        }
        try {
            producer.send(new ProducerRecord<>(topic, partition, bytes(key), bytes(value))).get(timeoutMillis, TimeUnit.MILLISECONDS);
            return new ProducerOutcomeReport.Attempt(actor, action, topic, partition, true, "", java.util.OptionalInt.empty(), false);
        } catch (ExecutionException failure) {
            var cause = failure.getCause();
            if (!(cause instanceof KafkaException) || cause instanceof InterruptException) throw failure;
            return attemptFailure(actor, action, topic, partition, cause);
        } catch (TimeoutException expired) {
            throw new IllegalStateException(expired);
        } catch (KafkaException refused) {
            if (refused instanceof InterruptException) throw refused;
            return attemptFailure(actor, action, topic, partition, refused);
        }
    }

    private static ProducerOutcomeReport.Attempt attemptFailure(String actor, studio.goodlabs.kafka.kestrel.domain.identity.ActionId action, String topic, int partition, Throwable cause) {
        int code = Errors.forException(cause).code();
        return new ProducerOutcomeReport.Attempt(actor, action, topic, partition, false, String.valueOf(cause),
                code > 0 && Errors.forException(cause) != Errors.UNKNOWN_SERVER_ERROR ? java.util.OptionalInt.of(code) : java.util.OptionalInt.empty(), false);
    }

    /**
     * Attempts to commit the open transaction within the operation's own budget and reports what became of it. A refusal leaves the producer unresolved for an abandon; a success
     * also ends the open transaction for the plan's next disposal. A local timeout is neither a refusal nor a success: it fails the invocation (the same contract as the managed
     * executor), never a CommitAttempt receipt with {@code returnedBeforeDeadline=true}.
     */
    ProducerOutcomeReport.CommitAttempt commitAttempt(String actor, studio.goodlabs.kafka.kestrel.domain.identity.ActionId action, long timeoutMillis) {
        if (!inTransaction || !queued.isEmpty()) throw new IllegalStateException("CommitAttempt needs an active transaction with no outstanding callbacks");
        var done = new CompletableFuture<ProducerOutcomeReport.CommitAttempt>();
        var worker = new Thread(() -> {
            try {
                producer.commitTransaction();
                done.complete(new ProducerOutcomeReport.CommitAttempt(actor, action, "", java.util.OptionalInt.empty(), true));
            } catch (KafkaException refusal) {
                if (refusal instanceof InterruptException || refusal instanceof org.apache.kafka.common.errors.TimeoutException) {
                    done.completeExceptionally(refusal);
                    return;
                }
                var errors = Errors.forException(refusal);
                done.complete(new ProducerOutcomeReport.CommitAttempt(actor, action, refusal.getClass().getName(),
                        errors == Errors.UNKNOWN_SERVER_ERROR || errors == Errors.NONE ? java.util.OptionalInt.empty() : java.util.OptionalInt.of(errors.code()), true));
            } catch (RuntimeException failure) {
                done.completeExceptionally(failure);
            }
        }, "transactional-producer-commit-attempt");
        worker.setDaemon(true);
        worker.start();
        try {
            var receipt = done.get(Math.max(1, timeoutMillis), TimeUnit.MILLISECONDS);
            inTransaction = false;
            unresolved = true;
            return receipt;
        } catch (TimeoutException expired) {
            throw new IllegalStateException("commit did not return before its deadline", expired);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new InterruptException(interrupted);
        } catch (ExecutionException failed) {
            var cause = failed.getCause();
            if (cause instanceof RuntimeException runtime) throw runtime;
            throw new IllegalStateException(cause);
        }
    }

    /**
     * Disposes of the producer. An optional abort is an attempt only, bounded by the operation's timeout as a settlement abort is (#525, S24d); its error is observed here and never
     * reported as a commit outcome. Returns the abort error (empty when none was attempted or the abort completed).
     */
    String abandon(boolean attemptAbort, long timeoutMillis) {
        if (!inTransaction && !unresolved) throw new IllegalStateException("AbandonTransaction needs an active or failed transaction");
        String abortError = attemptAbort ? settle(timeoutMillis) : "";
        inTransaction = false;
        unresolved = false;
        producer.close(Duration.ZERO);
        return abortError;
    }

    @Override public void close() { producer.close(inTransaction || unresolved ? Duration.ZERO : Duration.ofSeconds(5)); }
}
