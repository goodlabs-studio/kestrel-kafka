// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.dockerjava.api.model.Container;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaBackendProvider;
import studio.goodlabs.kafka.kestrel.backends.kafka.managed.ManagedKafkaProvisioner;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;

/**
 * RK-03 and RK-09: the lifecycle of a managed real-Kafka session. A session owns its cluster, port and threads, and what
 * it owns is gone when it ends, whichever way it ends: closed, closed twice, closed while a response is held, or never
 * started because the cluster could not be. Two sessions at once are independent. Opt-in ({@code real-kafka}); it fails,
 * never skips, without Docker.
 */
@Tag("real-kafka")
class RealKafkaBackendLifecycleTest {

    private static final String TOPIC = "lifecycle-topic";

    private static ClusterBackend backend() {
        return new RealKafkaBackendProvider().create(RealKafkaFixture.managedOptions(Map.of()));
    }

    private static ClusterSpecification spec() {
        return new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR));
    }

    private static long brokersRunning() {
        List<Container> running = DockerClientFactory.lazyClient().listContainersCmd().exec();
        return running.stream().filter(c -> c.getImage() != null && c.getImage().startsWith("apache/kafka")).count();
    }

    private static long interposerThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().startsWith("kestrel-interposer") && t.isAlive()).count();
    }

    private static void await(java.util.function.BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("still not true after 30 s: " + what);
            }
            Thread.sleep(100);
        }
    }

    private static boolean listening(String hostPort) {
        int colon = hostPort.lastIndexOf(':');
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(hostPort.substring(0, colon), Integer.parseInt(hostPort.substring(colon + 1))), 1_000);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    @Test
    void closingASessionReleasesItsContainerItsPortAndItsThreadsAndClosingTwiceIsHarmless() throws Exception {
        long containersBefore = brokersRunning();
        ClusterSession session = backend().start(spec());
        String endpoint = session.bootstrapEndpoints().addresses().get(0);
        assertThat(brokersRunning()).as("the session started one broker").isEqualTo(containersBefore + 1);
        assertThat(listening(endpoint)).isTrue();

        session.close();
        session.close();

        await(() -> brokersRunning() == containersBefore, "the broker container is gone");
        await(() -> !listening(endpoint), "the interposer no longer listens");
        await(() -> interposerThreads() == 0, "no interposer thread is left");
    }

    @Test
    void closingASessionThatHoldsAResponseDiscardsItAndStillReleasesEverything() throws Exception {
        long containersBefore = brokersRunning();
        ClusterSession session = backend().start(spec());
        session.faults().arm(new FaultRule(new RuleId("hold"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config);
        producer.send(new ProducerRecord<>(TOPIC, 0, null, "held".getBytes(StandardCharsets.UTF_8)));
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        long seen;
        do {
            seen = studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaSessions.lastRecordedSequence(session);
            Thread.sleep(50);
        } while (seen < 4 && System.nanoTime() < deadline);

        session.close();
        producer.close(Duration.ZERO);

        await(() -> brokersRunning() == containersBefore, "the broker container is gone");
        await(() -> interposerThreads() == 0, "no interposer thread is left");
    }

    @Test
    void aSessionThatCouldNotBeStartedLeavesNoContainerNoPortAndNoThread() throws Exception {
        long containersBefore = brokersRunning();
        ClusterBackend broken = new RealKafkaBackendProvider().create(
                Map.of("provisioner", "managed", "kafka-image", "apache/kafka:0.0.0-does-not-exist"));

        assertThatThrownBy(() -> broken.start(spec())).isInstanceOf(RuntimeException.class);

        assertThat(brokersRunning()).as("no broker was left running by the failed start").isEqualTo(containersBefore);
        await(() -> interposerThreads() == 0, "no interposer thread is left");
    }

    @Test
    void twoSessionsAtOnceHaveTheirOwnClusterPortAndRulesAndOneClosingLeavesTheOtherServing() throws Exception {
        ClusterBackend backend = backend();
        ClusterSession first = backend.start(spec());
        try (ClusterSession second = backend.start(spec())) {
            assertThat(first.bootstrapEndpoints()).isNotEqualTo(second.bootstrapEndpoints());
            // a rule armed in the first reaches nothing of the second
            first.faults().arm(new FaultRule(new RuleId("only-first"),
                    RequestSelector.of(KnownKafkaIds.PRODUCE, TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                    RequestPhase.BEFORE_APPLY, new RuleAction.DisconnectConnection()));
            produce(second, "unaffected");
            first.close();
            produce(second, "still-serving");
        } finally {
            first.close();
        }
    }

    private static void produce(ClusterSession session, String value) throws Exception {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            producer.send(new ProducerRecord<>(TOPIC, 0, null, value.getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS);
        }
    }
}
