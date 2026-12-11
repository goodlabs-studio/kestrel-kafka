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
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.goodlabs.kafka.kestrel.api.PhaseExecutor;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

// --8<-- [start:phase-executor]
/**
 * The order publisher as a {@link PhaseExecutor}, for a legacy phase recipe that has no typed plan yet. KESTREL walks the phases, so this class
 * holds no checkpoint name, no record value and no readback position: it publishes what it is told to publish and reports what its own consumer
 * read.
 */
final class OrderPublisherPhases implements PhaseExecutor {
    @Override public ClientProfile clientProfile() { return ClientProfile.declared("apache-kafka-java:3.9.2", Set.of()); }

    @Override public Set<Catalogue.Operation> operations() { return Set.of(Catalogue.Operation.PRODUCE); }

    @Override public Session open(BootstrapEndpoints endpoints) {
        var bootstrap = endpoints.asBootstrapServers();
        var publisher = new OrderPublisher(bootstrap, true);
        return new Session() {
            @Override public void perform(PhaseInputs inputs) throws Exception {
                for (var record : inputs.records()) publisher.publish(inputs.topic(), record.partition(), record.key(), record.value());
            }

            @Override public List<ReadbackReport.ObservedRecord> readback(ReadRequest request) {
                var config = new Properties();
                config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
                config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, request.isolation() == ReadIsolation.READ_COMMITTED ? "read_committed" : "read_uncommitted");
                var seen = new ArrayList<ReadbackReport.ObservedRecord>();
                try (var consumer = new KafkaConsumer<byte[], byte[]>(config)) {
                    var partitions = consumer.partitionsFor(request.topic()).stream().map(p -> new TopicPartition(request.topic(), p.partition())).toList();
                    consumer.assign(partitions);
                    consumer.seekToBeginning(partitions);
                    var ends = consumer.endOffsets(partitions);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                    while (partitions.stream().anyMatch(p -> consumer.position(p) < ends.get(p)) && System.nanoTime() < deadline)
                        consumer.poll(Duration.ofMillis(200)).forEach(r -> seen.add(new ReadbackReport.ObservedRecord(r.partition(), r.offset(),
                                r.key() == null ? null : new String(r.key(), StandardCharsets.UTF_8), new String(r.value(), StandardCharsets.UTF_8))));
                }
                return seen;
            }

            @Override public void close() { publisher.close(); }
        };
    }
}
// --8<-- [end:phase-executor]
