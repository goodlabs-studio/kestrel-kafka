// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import static org.assertj.core.api.Assertions.assertThat;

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
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.ExternalRun;
import studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunOptions;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * A catalogue experiment, reused from a project that sees only the published artifacts: discover a revision, bind its
 * parameters, and run it with a workload you drive yourself. The packaged distribution has no managed workload executor,
 * so a packaged consumer runs a catalogue definition as an external workload: KESTREL owns the cluster, the fault and the
 * verdict, and the test drives an ordinary Kafka producer through the checkpoints the definition declares.
 *
 * <p>The engine's verdict does not replace the test's own checks: the definition requires the workload to read its
 * records back through the system under test, and a difference fails the outer test even when the engine passes.
 */
@Timeout(300)
class PackagedCatalogueTest {

    // --8<-- [start:catalogue-bind]
    private static final Catalogue.Reference LOST_ACKNOWLEDGEMENT =
            new Catalogue.Reference("produce.after-apply-response-loss-retry", "4");

    private static Kestrel kestrel(Path sidecarCache) {
        return Kestrel.builder()
                .defaultTarget(new ExecutionTarget("kfake", Map.of("cache-dir", sidecarCache.toString())))
                .build();
    }

    @Test
    void aCatalogueRevisionIsDiscoveredAndBoundWithoutProvisioningAnything(@TempDir Path cache) {
        try (Kestrel kestrel = kestrel(cache)) {
            assertThat(kestrel.catalogue().listDescriptors())
                    .extracting(Catalogue.Descriptor::reference)
                    .contains(LOST_ACKNOWLEDGEMENT);

            // Instantiation is read-only: it binds the parameters and provisions nothing.
            Catalogue.Entry entry =
                    kestrel.catalogue().instantiate(LOST_ACKNOWLEDGEMENT, Map.of("topic", "orders", "prefix", "example-"));

            assertThat(entry.phases())
                    .extracting(Catalogue.Phase::checkpoint)
                    .containsExactly("ready", "baseline", "retried", "");
        }
    }
    // --8<-- [end:catalogue-bind]

    // --8<-- [start:catalogue-external-run]
    @Test
    void aCatalogueExperimentRunsWithAWorkloadTheTestDrives(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = kestrel(cache)) {
            Catalogue.Entry entry =
                    kestrel.catalogue().instantiate(LOST_ACKNOWLEDGEMENT, Map.of("topic", "orders", "prefix", "example-"));
            ExternalWorkloadBinding binding =
                    ExternalWorkloadBinding.untyped(ClientProfile.declared("apache-kafka-java:3.9.0", Set.of()));
            RunOptions options = new RunOptions(new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())));

            try (ExternalRun run = kestrel.scenarios().startExternal(entry, options, binding)) {
                ExternalRun.State state = run.state();
                while (state.bootstrapServers().isEmpty()) {
                    state = run.awaitChange(state, Duration.ofSeconds(10));
                }
                String bootstrap = state.bootstrapServers().get(0);

                // The phases of the definition, in order: arrive at a checkpoint, wait for its resume, then send.
                try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(idempotentProducer(bootstrap))) {
                    arriveAndAwaitResume(run, "ready");
                    send(producer, "example-before");
                    arriveAndAwaitResume(run, "baseline");
                    send(producer, "example-ambiguous");
                    arriveAndAwaitResume(run, "retried");
                    send(producer, "example-after");
                }
                List<String> readBack = readBack(bootstrap, 3);
                run.complete(new ExternalRun.Bare());

                assertThat(run.await(Duration.ofSeconds(60)).scenario().outcome())
                        .isInstanceOfSatisfying(ScenarioOutcome.Passed.class, passed ->
                                assertThat(passed.assertions()).allMatch(AssertionResult::passed));
                // The caller's own duty, checked whatever the engine says.
                assertThat(readBack).containsExactly("example-before", "example-ambiguous", "example-after");
            }
        }
    }

    private static void arriveAndAwaitResume(ExternalRun run, String checkpoint) throws Exception {
        run.arrive(checkpoint);
        ExternalRun.State state = run.state();
        while (!state.resumed().contains(checkpoint)) {
            state = run.awaitChange(state, Duration.ofSeconds(10));
        }
    }
    // --8<-- [end:catalogue-external-run]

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
        producer.send(new ProducerRecord<>("orders", 0, null, value.getBytes(StandardCharsets.UTF_8)))
                .get(30, TimeUnit.SECONDS);
    }

    private static List<String> readBack(String bootstrap, int expected) {
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<String> values = new ArrayList<>();
        TopicPartition partition = new TopicPartition("orders", 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (values.size() < expected && System.nanoTime() < deadline) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(200))) {
                    values.add(new String(record.value(), StandardCharsets.UTF_8));
                }
            }
        }
        return values;
    }
}
