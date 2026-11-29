// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.spike;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

/**
 * Spike 5: can an unmodified Java Kafka client use kfake over TCP? Also repeats, with the
 * Java client, the after-apply and leader-change scenarios the Go tests exercise with
 * franz-go, so the evidence does not depend on one client library.
 *
 * <p>Opt-in: {@code ./gradlew -Pkestrel.spikes :kestrel-spikes:kfake-java-client:test}.
 */
class KfakeJavaClientSpikeTest {

    private static final String TOPIC = "orders";

    private static Properties producerProps(String bootstrap, boolean idempotent) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, String.valueOf(idempotent));
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        // Keep recovery quick: a lost acknowledgment is noticed through the connection close,
        // not through these timeouts, but a bug should fail fast rather than hang.
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        p.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, "50");
        p.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, "1000");
        return p;
    }

    private static void sendAll(String bootstrap, boolean idempotent, int from, int to) throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps(bootstrap, idempotent))) {
            for (int i = from; i <= to; i++) {
                producer.send(new ProducerRecord<>(TOPIC, 0, null, "r" + i)).get(30, TimeUnit.SECONDS);
            }
        }
    }

    /** Reads partition 0 from the start until it has {@code expected} records, or fails. */
    private static List<String> readPartition0(String bootstrap, int expected) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<String> values = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            TopicPartition tp = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (values.size() < expected && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    values.add(r.value());
                }
            }
            // Read a little further so extra (duplicate) records would be seen too.
            for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                values.add(r.value());
            }
        }
        return values;
    }

    @Test
    void javaProducerAndConsumerWorkOverTcp() throws Exception {
        try (SpikeBroker broker = SpikeBroker.start()) {
            sendAll(broker.bootstrapServers(), true, 1, 5);

            assertThat(readPartition0(broker.bootstrapServers(), 5)).containsExactly("r1", "r2", "r3", "r4", "r5");
            assertThat(broker.highWatermark(TOPIC, 0)).isEqualTo(5);
        }
    }

    @Test
    void javaConsumerGroupJoinsAndReadsThroughTheGroupProtocol() throws Exception {
        try (SpikeBroker broker = SpikeBroker.start()) {
            sendAll(broker.bootstrapServers(), true, 1, 3);

            Properties p = new Properties();
            p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.bootstrapServers());
            p.put(ConsumerConfig.GROUP_ID_CONFIG, "spike-" + UUID.randomUUID());
            p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            List<String> values = new ArrayList<>();
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
                consumer.subscribe(List.of(TOPIC));
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (values.size() < 3 && System.nanoTime() < deadline) {
                    consumer.poll(Duration.ofMillis(500)).forEach(r -> {
                        if (r.partition() == 0) {
                            values.add(r.value());
                        }
                    });
                }
                consumer.commitSync();
            }
            assertThat(values).containsExactly("r1", "r2", "r3");
        }
    }

    @Test
    void idempotentJavaProducerSurvivesALostAcknowledgmentAfterApply() throws Exception {
        try (SpikeBroker broker = SpikeBroker.start("-close-after-apply-on-produce", "3")) {
            sendAll(broker.bootstrapServers(), true, 1, 5);

            assertThat(broker.fired()).as("acknowledgments withheld").isEqualTo(1);
            assertThat(readPartition0(broker.bootstrapServers(), 5))
                    .as("no duplicates, nothing lost")
                    .containsExactly("r1", "r2", "r3", "r4", "r5");
        }
    }

    @Test
    void nonIdempotentJavaProducerDuplicatesAfterALostAcknowledgment() throws Exception {
        try (SpikeBroker broker = SpikeBroker.start("-close-after-apply-on-produce", "3")) {
            sendAll(broker.bootstrapServers(), false, 1, 5);

            assertThat(broker.fired()).isEqualTo(1);
            assertThat(readPartition0(broker.bootstrapServers(), 6))
                    .as("r3 was applied, unacknowledged, and sent again")
                    .containsExactly("r1", "r2", "r3", "r3", "r4", "r5");
        }
    }

    @Test
    void javaProducerRecoversWhenTheLeaderMoves() throws Exception {
        try (SpikeBroker broker = SpikeBroker.start();
                KafkaProducer<String, String> producer =
                        new KafkaProducer<>(producerProps(broker.bootstrapServers(), true))) {
            for (int i = 1; i <= 3; i++) {
                producer.send(new ProducerRecord<>(TOPIC, 0, null, "r" + i)).get(30, TimeUnit.SECONDS);
            }
            int before = broker.leader(TOPIC, 0);
            int target = (before + 1) % 3;
            assertThat(broker.command("move-leader " + TOPIC + " 0 " + target)).isEqualTo("ok");
            assertThat(broker.leader(TOPIC, 0)).isEqualTo(target);

            for (int i = 4; i <= 6; i++) {
                producer.send(new ProducerRecord<>(TOPIC, 0, null, "r" + i)).get(30, TimeUnit.SECONDS);
            }
            assertThat(readPartition0(broker.bootstrapServers(), 6))
                    .containsExactly("r1", "r2", "r3", "r4", "r5", "r6");
        }
    }

    @Test
    void sessionsAreSeparateProcessesWithSeparateAddresses() throws Exception {
        try (SpikeBroker a = SpikeBroker.start();
                SpikeBroker b = SpikeBroker.start()) {
            assertThat(a.bootstrapServers()).isNotEqualTo(b.bootstrapServers());
            sendAll(a.bootstrapServers(), true, 1, 2);

            assertThat(a.highWatermark(TOPIC, 0)).isEqualTo(2);
            assertThat(b.highWatermark(TOPIC, 0)).isEqualTo(0);
            assertThat(Map.of("a", a.bootstrapServers(), "b", b.bootstrapServers())).hasSize(2);
        }
    }
}
