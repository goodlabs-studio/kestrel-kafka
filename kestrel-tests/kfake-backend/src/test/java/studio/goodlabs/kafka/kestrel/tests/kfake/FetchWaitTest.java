// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * D5b-11: {@code fetch.min.bytes} and {@code fetch.max.wait.ms}, driven by an unmodified Kafka consumer against the real
 * sidecar. The broker holds a Fetch that cannot yet fill {@code min.bytes} until the wait is over, and answers at once when it
 * can. The assertions are one-sided bounds with a wide margin, never a measurement of how fast the broker is: a lower bound for
 * "held back by about the wait" and a bound far above the wait for "not held back". Nothing here is a fault rule and no
 * capability is advertised; it proves the observable timing of the cluster the backend serves.
 */
class FetchWaitTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    private static final TopicPartition PARTITION = new TopicPartition("contract-topic", 0);
    private static final long MAX_WAIT_MS = 2_000;

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    private static KafkaConsumer<byte[], byte[]> consumer(ClusterSession session, int minBytes, long maxWaitMs) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, minBytes);
        config.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, (int) maxWaitMs);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);
        KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config);
        consumer.assign(List.of(PARTITION));
        return consumer;
    }

    private static void produce(ClusterSession session, int records) throws Exception {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            for (int i = 0; i < records; i++) {
                producer.send(new ProducerRecord<>("contract-topic", 0, null, ("v" + i).getBytes())).get(15, TimeUnit.SECONDS);
            }
        }
    }

    /** One poll with a generous bound, timed: how long it took and how many records it returned. */
    private record Polled(long millis, int count) {}

    private static Polled timedPoll(KafkaConsumer<byte[], byte[]> consumer) {
        long start = System.nanoTime();
        int count = consumer.poll(Duration.ofSeconds(20)).count();
        return new Polled(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start), count);
    }

    @Test
    void aFetchThatCannotFillMinBytesIsHeldUntilTheMaxWaitAndAFetchThatCanIsAnsweredAtOnce() throws Exception {
        try (ClusterSession session = GrpcClusterBackend.connect(sidecar.channel()).start(SPEC)) {
            // An empty partition: the Fetch is held for the wait and answered empty. The consumer's own poll returns only then.
            KafkaConsumer<byte[], byte[]> idle = consumer(session, 1, MAX_WAIT_MS);
            try {
                idle.poll(Duration.ofSeconds(10)); // the first poll also pays for metadata and the first connection
                Polled polled = timedPoll(idle);
                assertThat(polled.count()).as("nothing to fetch").isZero();
                assertThat(polled.millis()).as("an empty partition holds a Fetch for about the wait (bound %d ms)", MAX_WAIT_MS)
                        .isGreaterThanOrEqualTo(MAX_WAIT_MS * 3 / 4);
            } finally {
                idle.close(Duration.ofSeconds(1));
            }

            // One small record, and a min.bytes it cannot reach: the broker still holds the Fetch for the wait, then answers with
            // what it has. The record is delivered, but not before the wait is over.
            produce(session, 1);
            KafkaConsumer<byte[], byte[]> patient = consumer(session, 1_000_000, MAX_WAIT_MS);
            try {
                patient.poll(Duration.ofMillis(100)); // assignment and metadata; this poll's fetch is not the one measured
                Polled polled = timedPoll(patient);
                long waited = polled.millis();
                int delivered = polled.count();
                if (delivered == 0) {
                    Polled again = timedPoll(patient);
                    waited += again.millis();
                    delivered = again.count();
                }
                assertThat(delivered).as("the record is delivered when the wait expires").isEqualTo(1);
                assertThat(waited).as("a Fetch that cannot fill min.bytes waits for the max wait").isGreaterThanOrEqualTo(MAX_WAIT_MS * 3 / 4);
            } finally {
                patient.close(Duration.ofSeconds(1));
            }

            // The same record with min.bytes 1 and a much longer wait: answered at once, far inside the wait.
            KafkaConsumer<byte[], byte[]> eager = consumer(session, 1, 20_000);
            try {
                long start = System.nanoTime();
                int got = 0;
                while (got == 0 && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(20)) {
                    got += eager.poll(Duration.ofSeconds(5)).count();
                }
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertThat(got).isEqualTo(1);
                assertThat(elapsed).as("min.bytes is met, so the Fetch is not held for its 20 s wait").isLessThan(10_000);
            } finally {
                eager.close(Duration.ofSeconds(1));
            }
        }
    }
}
