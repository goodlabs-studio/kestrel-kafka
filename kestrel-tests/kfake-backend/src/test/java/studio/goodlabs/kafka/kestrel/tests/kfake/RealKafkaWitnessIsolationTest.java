// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaBackendProvider;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaSessions;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;

/**
 * RK-L1: an independent witness never passes through the fault interposer (ADR-0021). The evidence of a conformance run is
 * only independent if the client that reads Kafka's state cannot be matched by a rule, delayed, or counted, however the
 * cluster's metadata changes. That rests on the named listeners of the broker: it returns, in every metadata answer, the
 * advertised address of the listener a request arrived on, so a client bootstrapped on the witness listener is routed to
 * witness addresses for every broker it learns of.
 *
 * <p>Opt-in ({@code real-kafka}); it fails, never skips, without Docker.
 */
@Tag("real-kafka")
class RealKafkaWitnessIsolationTest {

    private static final String TOPIC = "isolation-topic";

    private static ClusterSession start() {
        return new RealKafkaBackendProvider().create(RealKafkaFixture.managedOptions(Map.of()))
                .start(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR)));
    }

    private static int port(String hostPort) {
        return Integer.parseInt(hostPort.substring(hostPort.lastIndexOf(':') + 1));
    }

    @Test
    void theWitnessLearnsOnlyWitnessEndpointsFromTheClusterAndNeverTheInterposers() throws Exception {
        try (ClusterSession session = start()) {
            int witnessPort = port(RealKafkaSessions.witnessBootstrap(session));
            int interposerPort = port(KafkaTraffic.bootstrap(session));
            assertThat(witnessPort).as("two listeners, two ports").isNotEqualTo(interposerPort);

            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, RealKafkaSessions.witnessBootstrap(session));
            try (Admin admin = Admin.create(config)) {
                List<Node> nodes = List.copyOf(admin.describeCluster().nodes().get(30, TimeUnit.SECONDS));

                assertThat(nodes).as("the cluster the witness learned of").isNotEmpty();
                assertThat(nodes).extracting(Node::port)
                        .as("every broker the witness was told about is on the witness listener, none on the interposer")
                        .containsOnly(witnessPort);
            }
            assertThat(RealKafkaSessions.acceptedConnections(session))
                    .as("the interposer accepted nothing from a client that used only the witness listener").isEmpty();
        }
    }

    @Test
    void aWitnessThatProducesAndScansLeavesNoTraceInTheInterposerBeforeAndAfterAFault() throws Exception {
        try (ClusterSession session = start()) {
            String witness = RealKafkaSessions.witnessBootstrap(session);

            produce(witness, "before");
            assertThat(scan(witness)).containsExactly("before");
            assertThat(RealKafkaSessions.acceptedConnections(session)).as("before any workload client exists").isEmpty();

            // The workload goes through the interposer: that is what it is for, and it is counted.
            produce(KafkaTraffic.bootstrap(session), "through-the-interposer");
            int afterWorkload = RealKafkaSessions.acceptedConnections(session).size();
            assertThat(afterWorkload).as("a client on the workload listener is seen by the interposer").isPositive();

            // Then the witness reads and writes again: the interposer sees nothing more of it.
            produce(witness, "after");
            assertThat(scan(witness)).containsExactly("before", "through-the-interposer", "after");
            assertThat(RealKafkaSessions.acceptedConnections(session))
                    .as("the witness opened no connection to the interposer, however much it read").hasSize(afterWorkload);
        }
    }

    @Test
    void aClientOnTheWorkloadListenerIsDetectedSoTheIsolationCheckCanBite() throws Exception {
        // The negative control: the same check, applied to a client that was wrongly bootstrapped on the interposer.
        try (ClusterSession session = start()) {
            assertThat(RealKafkaSessions.acceptedConnections(session)).isEmpty();

            produce(KafkaTraffic.bootstrap(session), "wrongly-interposed-witness");

            assertThat(RealKafkaSessions.acceptedConnections(session))
                    .as("a witness that used the workload listener would have been accepted by the interposer").isNotEmpty();
        }
    }

    @Test
    void backendLogReadUsesWitnessListenerAndReportsBothTransactionIsolationViews() throws Exception {
        try (ClusterSession session = start()) {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, RealKafkaSessions.witnessBootstrap(session));
            config.put(ProducerConfig.ACKS_CONFIG, "all");
            config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "log-witness-transaction");
            config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
                producer.initTransactions();
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(TOPIC, 0, null, new byte[0])).get(30, TimeUnit.SECONDS);
                producer.commitTransaction();
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(TOPIC, 0, new byte[0], null)).get(30, TimeUnit.SECONDS);
                producer.abortTransaction();
            }
            var raw = log(session, studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED, 10);
            var committed = log(session, studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED, 10);
            assertThat(raw.complete()).isTrue();
            assertThat(committed.complete()).isTrue();
            assertThat(raw.logStart()).isZero();
            assertThat(raw.end()).isEqualTo(4);
            assertThat(committed.end()).isEqualTo(4);
            assertThat(raw.records()).containsExactly(new studio.goodlabs.kafka.kestrel.domain.state.StateValue.LogRecord(0, null, new byte[0]),
                    new studio.goodlabs.kafka.kestrel.domain.state.StateValue.LogRecord(2, new byte[0], null));
            assertThat(committed.records()).containsExactly(raw.records().get(0));
            var bounded = log(session, studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED, 1);
            assertThat(bounded.complete()).isFalse();
            assertThat(bounded.records()).containsExactly(raw.records().get(0));
            // An exact limit with only invisible control/aborted records remaining is still complete.
            assertThat(log(session, studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED, 1)).isEqualTo(committed);
            assertThat(RealKafkaSessions.acceptedConnections(session)).isEmpty();
        }
    }

    private static studio.goodlabs.kafka.kestrel.domain.state.StateValue.LogValue log(ClusterSession session,
            studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation isolation, int limit) {
        var q = new studio.goodlabs.kafka.kestrel.domain.state.StateQuery.LogRead(
                new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(TOPIC, 0), limit, isolation);
        var snapshot = session.state().snapshot(studio.goodlabs.kafka.kestrel.domain.state.StateRequest.unordered(q));
        assertThat(snapshot.guarantee()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee.UNORDERED);
        assertThat(snapshot.answer()).isInstanceOf(studio.goodlabs.kafka.kestrel.domain.state.StateAnswer.Present.class);
        return (studio.goodlabs.kafka.kestrel.domain.state.StateValue.LogValue)
                ((studio.goodlabs.kafka.kestrel.domain.state.StateAnswer.Present) snapshot.answer()).value();
    }

    private static void produce(String bootstrap, String value) throws Exception {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            producer.send(new ProducerRecord<>(TOPIC, 0, null, value.getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS);
        }
    }

    private static List<String> scan(String bootstrap) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        TopicPartition partition = new TopicPartition(TOPIC, 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            List<String> values = new java.util.ArrayList<>();
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (consumer.position(partition) < end && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(300)).forEach(r -> values.add(new String(r.value(), StandardCharsets.UTF_8)));
            }
            return values;
        }
    }
}
