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
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * The external-lane harness of the run-synchronization workflows (W6, W7), which test the lane itself: a consumer that owns the control loop
 * waits for the run's endpoints and for each resume with the run's own bounded waits, never a loop of its own. It declares its own experiment (three acknowledged sends with a pause
 * between them), since the lane is where a consumer owns the sequence and the definition has no typed plan. A consumer that wants KESTREL to own the sequence binds its implementation instead
 * ({@code OrderPublisherBinding}), and no workflow that judges an implementation uses this class.
 */
final class RecipeClient {
    /** The consumer's own untyped definition: it drives the sends, and KESTREL judges the Produce traffic it observed. */
    static final PortableScenario DEFINITION = ScenarioBuilder.named("external-lane-produce")
            .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)))
            .steps(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("ready"), new Step.ResumeWorkload("ready"),
                    new Step.AwaitWorkloadCheckpoint("baseline"), new Step.ResumeWorkload("baseline"),
                    new Step.AwaitWorkloadCheckpoint("retried"), new Step.ResumeWorkload("retried"), new Step.AwaitWorkload())
            .assertions(new RequestObservedAssertion(java.util.Optional.of(KnownKafkaIds.PRODUCE), 3))
            .deadline(Duration.ofMinutes(3)).buildExternalPortable();
    static final Duration BOUND = Duration.ofSeconds(60);

    private RecipeClient() {}

    static Kestrel kestrel(Path sidecarCache) {
        return Kestrel.builder().defaultTarget(target(sidecarCache)).build();
    }

    static ExecutionTarget target(Path sidecarCache) {
        return new ExecutionTarget("kfake", Map.of("cache-dir", sidecarCache.toString()));
    }

    static ExternalRun start(Kestrel kestrel, Path sidecarCache) {
        var binding = ExternalWorkloadBinding.untyped(ClientProfile.declared("apache-kafka-java:3.9.2", Set.of()));
        return kestrel.scenarios().startExternal(ExecutionRequest.of(DEFINITION).on(target(sidecarCache)).external(binding));
    }

    /** Drives the experiment's sends to the end, with the waits the run offers, and completes with nothing to report. */
    static void driveToCompletion(ExternalRun run, String bootstrap) throws Exception {
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(idempotentProducer(bootstrap))) {
            run.arriveAndAwaitResume("ready", BOUND);
            send(producer, "example-before");
            run.arriveAndAwaitResume("baseline", BOUND);
            send(producer, "example-ambiguous");
            run.arriveAndAwaitResume("retried", BOUND);
            send(producer, "example-after");
        }
        run.complete(new ExternalRun.Bare());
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
}
