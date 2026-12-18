// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;

// --8<-- [start:system-under-test]
/**
 * The application under test: a small publisher a team owns. Its recovery behavior is what an experiment judges. It also keeps a local
 * cache of what it last published, which a product operator clears with {@link #flushCache()}; that is a product action, not a Kafka one.
 */
final class OrderPublisher implements AutoCloseable {
    private final KafkaProducer<byte[], byte[]> producer;
    private final boolean retries;
    private final List<String> cache = new ArrayList<>();

    OrderPublisher(String bootstrap, boolean resilient) {
        var config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
        config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        // The defect: "fire and forget" without idempotence or retries, swallowing the failure it cannot report.
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, resilient);
        config.put(ProducerConfig.ACKS_CONFIG, resilient ? "all" : "1");
        if (!resilient) config.put(ProducerConfig.RETRIES_CONFIG, 0);
        this.producer = new KafkaProducer<>(config);
        this.retries = resilient;
    }

    /** What became of one publish: where the broker acknowledged it, or the error the client saw ({@code error} is empty exactly when acknowledged). */
    record Sent(long offset, String error) {}

    /** Publishes and waits for the broker's answer. A defective publisher swallows a failure it cannot report, but still knows what it saw. */
    Sent publish(String topic, int partition, String key, String value) throws Exception {
        try {
            return new Sent(send(topic, partition, key, value).get(60, TimeUnit.SECONDS).offset(), "");
        } catch (Exception failed) {
            if (retries) throw failed;
            return new Sent(-1, String.valueOf(failed));
        }
    }

    /** Hands the record to the client and returns its pending acknowledgement. */
    Future<RecordMetadata> send(String topic, int partition, String key, String value) {
        cache.add(value);
        return producer.send(new ProducerRecord<>(topic, partition, key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                value.getBytes(StandardCharsets.UTF_8)));
    }

    /** Asks the cluster where the topic's partitions are, as the product does before it routes by partition. */
    void refreshMetadata(String topic) { producer.partitionsFor(topic); }

    /** Product operator action: forget what was last published (the caller records its progress where Kafka can show it). */
    void flushCache() { cache.clear(); }

    boolean cacheIsEmpty() { return cache.isEmpty(); }

    /** How many records this publisher has sent and not yet forgotten. */
    int cached() { return cache.size(); }

    @Override public void close() { producer.close(Duration.ofSeconds(5)); }
}
// --8<-- [end:system-under-test]
