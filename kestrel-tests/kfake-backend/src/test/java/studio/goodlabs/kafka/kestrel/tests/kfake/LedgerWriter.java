// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * The application under test: a small ledger a team owns, which writes its entries in transactions on an unmodified Kafka client. Its transaction behaviour
 * is what an experiment judges. A defective ledger begins its transaction lazily, inside the first write, and says nothing of having begun it; another
 * commits what it was told to abort (and says so, because it knows what it did).
 */
final class LedgerWriter implements AutoCloseable {
    private final KafkaProducer<byte[], byte[]> producer;
    private boolean initialized;
    private boolean inTransaction;

    LedgerWriter(String bootstrap, String transactionalId) {
        var config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        this.producer = new KafkaProducer<>(config);
    }

    /** Opens a transaction (the first use also establishes the ledger's transactional identity). */
    void begin() {
        if (!initialized) { producer.initTransactions(); initialized = true; }
        producer.beginTransaction();
        inTransaction = true;
    }

    /** Writes one entry inside the open transaction and waits for the broker's answer; opens the transaction first only if the ledger does that lazily. */
    long write(boolean beginLazily, String topic, int partition, String key, String value) throws Exception {
        if (beginLazily && !inTransaction) begin();
        return producer.send(new ProducerRecord<>(topic, partition, key == null ? null : key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8)))
                .get(60, TimeUnit.SECONDS).offset();
    }

    void commit() { producer.commitTransaction(); inTransaction = false; }

    void abort() { producer.abortTransaction(); inTransaction = false; }

    @Override public void close() { producer.close(Duration.ofSeconds(5)); }
}
