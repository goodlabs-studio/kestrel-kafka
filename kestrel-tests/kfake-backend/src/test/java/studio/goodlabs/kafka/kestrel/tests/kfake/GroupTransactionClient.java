// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * A team's transactional group client: it consumes one record of its input topic as a member of a consumer group, writes what it made of it, and commits the output and the
 * consumed position in one transaction (a consume-transform-produce session on the Kafka Java client). It does what the plan's operations ask of it and holds no expectation: it
 * reports the record it consumed and the outcome of each transition it made, exactly as it saw them. The Go reference binding's {@code grouptransaction.go} is its counterpart.
 *
 * <p>Everything is driven synchronously by the one thread that runs the plan, so the consumer is polled only while a record is being consumed (the heartbeat is the client's own).
 */
final class GroupTransactionClient implements AutoCloseable {
    /** One poll never waits longer than this, so a deadline is observed promptly; it bounds a wait and never infers behaviour. */
    private static final Duration POLL_SLICE = Duration.ofMillis(200);

    /** What one commit of a resolution did, as the client saw it. */
    record Commit(boolean committed, String commitError) {}

    /** The record one session consumed from its input topic and where its output was acknowledged. */
    record Processed(String inputTopic, int inputPartition, long inputOffset, String input, String outputTopic, int outputPartition, long outputOffset) {}

    private final KafkaProducer<byte[], byte[]> producer;
    private final KafkaConsumer<byte[], byte[]> consumer;
    private boolean identified;
    private boolean inTransaction;
    private TopicPartition consumed;
    private long nextOffset = -1;
    private boolean staged;

    GroupTransactionClient(String bootstrap, String actor, String group, String transactionalId, String inputTopic, int transactionTimeoutMillis, long blockMillis) {
        var producerConfig = new java.util.Properties();
        producerConfig.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        producerConfig.put(CommonClientConfigs.CLIENT_ID_CONFIG, "consumer-client." + actor);
        producerConfig.put(ProducerConfig.ACKS_CONFIG, "all");
        producerConfig.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producerConfig.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        if (transactionTimeoutMillis != 0) producerConfig.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, transactionTimeoutMillis);
        producerConfig.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        producerConfig.put(ProducerConfig.BATCH_SIZE_CONFIG, 0);
        producerConfig.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, blockMillis);
        var consumerConfig = new java.util.Properties();
        consumerConfig.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consumerConfig.put(CommonClientConfigs.CLIENT_ID_CONFIG, "consumer-client." + actor + "-input");
        consumerConfig.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        consumerConfig.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerConfig.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        consumerConfig.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerConfig.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        this.producer = new KafkaProducer<>(producerConfig, new ByteArraySerializer(), new ByteArraySerializer());
        KafkaConsumer<byte[], byte[]> created = null;
        try {
            created = new KafkaConsumer<>(consumerConfig, new ByteArrayDeserializer(), new ByteArrayDeserializer());
            created.subscribe(java.util.List.of(inputTopic));
        } catch (RuntimeException failure) {
            if (created != null) created.close(Duration.ZERO);
            producer.close(Duration.ZERO);
            throw failure;
        }
        this.consumer = created;
    }

    /** Establishes the transactional identity (once) and begins a transaction; the client's refusal is the exception. */
    void begin() {
        if (!identified) { producer.initTransactions(); identified = true; }
        producer.beginTransaction();
        inTransaction = true;
    }

    /** Consumes one record of the input and sends {@code output} to partition 0 of {@code topic} inside the open transaction; the offset is staged at the resolution. */
    Processed processOne(String topic, String output, long timeoutMillis) throws Exception {
        if (!inTransaction || consumed != null) throw new IllegalStateException("ProcessOne needs an open group transaction that has consumed nothing");
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        var record = consume(deadline);
        var metadata = producer.send(new ProducerRecord<>(topic, 0, null, bytes(output))).get(Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())), TimeUnit.MILLISECONDS);
        return new Processed(record.topic(), record.partition(), record.offset(), record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8), metadata.topic(), metadata.partition(), metadata.offset());
    }

    /**
     * Resolves the open transaction by committing the output and the staged consumed position, retried while it fails with a retriable error when {@code retryCommit} is set and
     * the budget lasts. What the client saw is the observation; a refused commit leaves the transaction to whoever recovers.
     */
    Commit resolve(long commitMillis, boolean retryCommit) {
        boolean committed = false;
        String commitError = "";
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(commitMillis);
        while (true) {
            try {
                stage();
                producer.commitTransaction();
                committed = true;
                commitError = "";
                break;
            } catch (KafkaException failure) {
                commitError = failure.getClass().getName();
                if (retryCommit && failure instanceof RetriableException && System.nanoTime() < deadline) continue;
                break;
            }
        }
        if (committed) ended();
        return new Commit(committed, commitError);
    }

    /**
     * A fresh session under the transactional identity of an original that did not commit, in the group of the original: it reprocesses the input (its record is the one the
     * original left uncommitted), writes {@code output} to partition 0 and commits both. Returns the value it consumed as it received it (an empty record value is the empty string).
     */
    static String recover(GroupTransactionClient fresh, String topic, String output, long timeoutMillis) throws Exception {
        fresh.begin();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        var record = fresh.consume(deadline);
        String value = record.value() == null ? "" : new String(record.value(), StandardCharsets.UTF_8);
        fresh.producer.send(new ProducerRecord<>(topic, 0, null, bytes(output))).get(Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())), TimeUnit.MILLISECONDS);
        fresh.stage();
        fresh.producer.commitTransaction();
        fresh.ended();
        return value;
    }

    private ConsumerRecord<byte[], byte[]> consume(long deadlineNanos) throws TimeoutException {
        while (true) {
            long left = deadlineNanos - System.nanoTime();
            if (left <= 0) throw new TimeoutException("no record arrived before the deadline");
            var records = consumer.poll(Duration.ofNanos(Math.min(left, POLL_SLICE.toNanos())));
            var iterator = records.iterator();
            if (!iterator.hasNext()) continue;
            var record = iterator.next();
            if (iterator.hasNext()) throw new IllegalStateException("more than one record was delivered to a single-record transaction");
            consumed = new TopicPartition(record.topic(), record.partition());
            nextOffset = record.offset() + 1;
            return record;
        }
    }

    /** Stages the consumed position in the open transaction, once (a retried commit stages it again only after a failed attempt). */
    private void stage() {
        if (consumed == null || staged) return;
        producer.sendOffsetsToTransaction(Map.of(consumed, new OffsetAndMetadata(nextOffset)), consumer.groupMetadata());
        staged = true;
    }

    private void ended() {
        inTransaction = false;
        consumed = null;
        nextOffset = -1;
        staged = false;
    }

    private static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }

    @Override public void close() {
        boolean interrupted = Thread.interrupted();
        try {
            try { producer.close(Duration.ofSeconds(2)); } finally { consumer.close(Duration.ofSeconds(5)); }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
