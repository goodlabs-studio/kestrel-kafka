// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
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
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.ExternalRun;
import studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * #455: a catalogue definition that declares a client readback judges it. The same experiment, with the same real client and
 * the same backend evidence, passes with a matching readback, fails with a differing one, and is never a pass when the
 * readback is not reported.
 */
class RequiredReadbackTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final String TOPIC = "orders";
    private static final Catalogue.Reference LOST_ACKNOWLEDGEMENT = new Catalogue.Reference(Catalogue.PRODUCE, "8");

    private enum Readback { MATCHING, OMITTED, DIFFERING, WRONG_ISOLATION }

    private static ExternalRun.State awaitState(ExternalRun run, java.util.function.Predicate<ExternalRun.State> ready) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        var state = run.state();
        while (!ready.test(state)) {
            if (state.terminal()) throw new AssertionError("the run ended before the awaited control state: " + run.outcome());
            long left = deadline - System.nanoTime();
            if (left <= 0) throw new AssertionError("control wait expired");
            state = run.awaitChange(state, Duration.ofNanos(left));
        }
        return state;
    }

    private static void arriveAndAwaitResume(ExternalRun run, String checkpoint) throws Exception {
        run.arrive(checkpoint);
        awaitState(run, s -> s.resumed().contains(checkpoint));
    }

    private static void send(KafkaProducer<byte[], byte[]> producer, String value) throws Exception {
        producer.send(new ProducerRecord<>(TOPIC, 0, null, value.getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS);
    }

    /** What the client actually reads from the partition, as the readback report records it. */
    private static List<ReadbackReport.ObservedRecord> read(String bootstrap, int expected) {
        var config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        var observed = new ArrayList<ReadbackReport.ObservedRecord>();
        try (var consumer = new KafkaConsumer<byte[], byte[]>(config)) {
            var partition = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (observed.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(r -> observed.add(new ReadbackReport.ObservedRecord(r.partition(), r.offset(),
                        r.key() == null ? null : new String(r.key(), StandardCharsets.UTF_8),
                        r.value() == null ? null : new String(r.value(), StandardCharsets.UTF_8))));
            }
        }
        assertThat(observed).as("the client's own readback").hasSize(expected);
        return observed;
    }

    private static ScenarioOutcome run(Readback mode) throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_ACKNOWLEDGEMENT, Map.of("topic", TOPIC));
            var binding = ExternalWorkloadBinding.untyped(ClientProfile.declared("apache-kafka-java", Set.of()));
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            try (var run = kestrel.scenarios().startExternal(ExecutionRequest.of(entry).on(target)
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).external(binding))) {
                var bootstrap = awaitState(run, s -> !s.bootstrapServers().isEmpty()).bootstrapServers().get(0);
                var config = new Properties();
                config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
                config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
                config.put(ProducerConfig.ACKS_CONFIG, "all");
                config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
                config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                List<ReadbackReport.ObservedRecord> atRetried;
                List<ReadbackReport.ObservedRecord> atEnd;
                try (var producer = new KafkaProducer<byte[], byte[]>(config)) {
                    arriveAndAwaitResume(run, "ready");
                    send(producer, "before");
                    arriveAndAwaitResume(run, "baseline");
                    send(producer, "ambiguous");
                    atRetried = read(bootstrap, 2);
                    arriveAndAwaitResume(run, "retried");
                    send(producer, "after");
                    atEnd = read(bootstrap, 3);
                }
                // Phases of the definition, by position: 0 ready, 1 baseline, 2 retried (checked), 3 final (checked).
                switch (mode) {
                    case OMITTED -> run.complete(new ExternalRun.Bare());
                    case MATCHING -> run.complete(ExternalRun.Legacy.readback(new ReadbackReport(List.of(
                            new ReadbackReport.Observation(2, ReadIsolation.READ_UNCOMMITTED, atRetried),
                            new ReadbackReport.Observation(3, ReadIsolation.READ_UNCOMMITTED, atEnd)))));
                    case DIFFERING -> {
                        var differing = new ArrayList<>(atEnd);
                        var last = differing.remove(differing.size() - 1);
                        differing.add(new ReadbackReport.ObservedRecord(last.partition(), last.offset(), last.key(), "not-what-was-sent"));
                        run.complete(ExternalRun.Legacy.readback(new ReadbackReport(List.of(
                                new ReadbackReport.Observation(2, ReadIsolation.READ_UNCOMMITTED, atRetried),
                                new ReadbackReport.Observation(3, ReadIsolation.READ_UNCOMMITTED, differing)))));
                    }
                    case WRONG_ISOLATION -> run.complete(ExternalRun.Legacy.readback(new ReadbackReport(List.of(
                            new ReadbackReport.Observation(2, ReadIsolation.READ_COMMITTED, atRetried),
                            new ReadbackReport.Observation(3, ReadIsolation.READ_COMMITTED, atEnd)))));
                }
                return run.await(BOUND).scenario().outcome();
            }
        }
    }

    @Test void aMatchingReadbackPasses() throws Exception {
        assertThat(run(Readback.MATCHING)).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test void anOmittedReadbackIsNeverAPass() throws Exception {
        var outcome = run(Readback.OMITTED);
        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
        assertThat(((ScenarioOutcome.Invalid) outcome).detail()).contains("required client readback").contains("did not report ReadbackReport");
    }

    @Test void aDifferingReadbackFails() throws Exception {
        var outcome = run(Readback.DIFFERING);
        assertThat(outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(((ScenarioOutcome.Failed) outcome).assertions()).filteredOn(a -> !a.passed())
                .extracting(a -> a.assertion()).containsExactly("required client readback");
    }

    @Test void aReadbackUnderTheWrongIsolationFails() throws Exception {
        assertThat(run(Readback.WRONG_ISOLATION)).isInstanceOf(ScenarioOutcome.Failed.class);
    }
}
