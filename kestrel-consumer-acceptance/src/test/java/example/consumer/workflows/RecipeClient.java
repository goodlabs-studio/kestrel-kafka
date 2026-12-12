// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.ExternalRun;
import studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The external-lane harness of the run-synchronization workflows (W6, W7), which test the lane itself: a consumer that owns the control loop
 * waits for the run's endpoints and for each resume with the run's own bounded waits, never a loop of its own. It is recipe-aware on purpose, since the lane
 * is where a consumer owns the sequence. A consumer that wants KESTREL to own the sequence binds its implementation instead
 * ({@code OrderPublisherBinding}, {@code OrderPublisherPhases}), and no workflow that judges an implementation uses this class.
 */
final class RecipeClient {
    static final Catalogue.Reference RECIPE = new Catalogue.Reference("produce.after-apply-response-loss-retry", "8");
    static final Duration BOUND = Duration.ofSeconds(60);

    private RecipeClient() {}

    static Kestrel kestrel(Path sidecarCache) {
        return Kestrel.builder().defaultTarget(target(sidecarCache)).build();
    }

    static ExecutionTarget target(Path sidecarCache) {
        return new ExecutionTarget("kfake", Map.of("cache-dir", sidecarCache.toString()));
    }

    static ExternalRun start(Kestrel kestrel, Path sidecarCache) {
        var entry = kestrel.catalogue().instantiate(RECIPE, Arguments.of("topic", "orders", "prefix", "example-"));
        var binding = ExternalWorkloadBinding.untyped(ClientProfile.declared("apache-kafka-java:3.9.2", Set.of()));
        return kestrel.scenarios().startExternal(ExecutionRequest.of(entry).on(target(sidecarCache)).external(binding));
    }

    /** Drives the recipe's declared operations to the end, with the waits the run offers, and completes with what the client read back. */
    static void driveToCompletion(ExternalRun run, String bootstrap) throws Exception {
        List<ReadbackReport.ObservedRecord> readAtRetried;
        List<ReadbackReport.ObservedRecord> readAtEnd;
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(idempotentProducer(bootstrap))) {
            run.arriveAndAwaitResume("ready", BOUND);
            send(producer, "example-before");
            run.arriveAndAwaitResume("baseline", BOUND);
            send(producer, "example-ambiguous");
            readAtRetried = readBack(bootstrap, 2);
            run.arriveAndAwaitResume("retried", BOUND);
            send(producer, "example-after");
            readAtEnd = readBack(bootstrap, 3);
        }
        run.complete(ExternalRun.Legacy.readback(new ReadbackReport(List.of(
                new ReadbackReport.Observation(2, ReadIsolation.READ_UNCOMMITTED, readAtRetried),
                new ReadbackReport.Observation(3, ReadIsolation.READ_UNCOMMITTED, readAtEnd)))));
    }

    private static Properties idempotentProducer(String bootstrap) {
        Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return config;
    }

    private static void send(KafkaProducer<byte[], byte[]> producer, String value) throws Exception {
        producer.send(new ProducerRecord<>("orders", 0, null, value.getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS);
    }

    private static List<ReadbackReport.ObservedRecord> readBack(String bootstrap, int expected) {
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<ReadbackReport.ObservedRecord> observed = new ArrayList<>();
        TopicPartition partition = new TopicPartition("orders", 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (observed.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> observed.add(new ReadbackReport.ObservedRecord(
                        record.partition(), record.offset(),
                        record.key() == null ? null : new String(record.key(), StandardCharsets.UTF_8),
                        record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8))));
            }
        }
        return observed;
    }
}
