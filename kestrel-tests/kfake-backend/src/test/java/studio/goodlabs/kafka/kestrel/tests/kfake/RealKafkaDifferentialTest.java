// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.conformance.Comparison;
import studio.goodlabs.kafka.kestrel.conformance.ConformanceReport;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan;
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.FaultEvidence;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Provenance;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Role;
import studio.goodlabs.kafka.kestrel.conformance.SideRunner;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaClientsFixture;

/**
 * Differential comparisons of ADR-0009 (#26): one workload per scenario, written once, run against the real Apache
 * Kafka reference and against the production kfake backend, and compared on what a client can see. The workload's own
 * client and a bounded scan of the log are the witnesses on both sides; neither backend is asked what it holds.
 *
 * <ul>
 *   <li>{@code produce.acked-durable}: an idempotent {@code acks=all} producer is acknowledged for ten records, and
 *       an independent consumer reads exactly those, once, in order.
 *   <li>{@code txn.commit-abort-visibility}: committed transactional records are visible to a {@code read_committed}
 *       consumer, an aborted one is not, and the physical log holds all of them. Offsets are not compared: transaction
 *       markers occupy offsets no consumer is shown, and the scan reports completeness by position, not by count.
 * </ul>
 *
 * <p>Docker-dependent, so it is tagged {@code real-kafka}, excluded from {@code test} and {@code build}, and run by
 * {@code ./gradlew :kestrel-tests:kfake-backend:realKafkaConformance}. It fails, never skips, without Docker. The
 * structured result of each scenario is written under {@code build/conformance} on a pass and on a failure.
 */
@Tag("real-kafka")
class RealKafkaDifferentialTest {

    private static final String RELEASE = RealKafkaFixture.RELEASE;

    /** A scenario: its identity, the topic it needs, what its workload reports, and which of that must agree. */
    private record Scenario(String id, String topic, Map<String, String> clientConfig, Comparison.Contract contract,
            Function<String, Map<String, String>> workload) {}

    private static final List<String> ACKED_VALUES = java.util.stream.IntStream.range(0, 10).mapToObj(i -> "v" + i).toList();

    private static final Scenario ACKED_DURABLE = new Scenario(
            "produce.acked-durable", "conformance-topic",
            Map.of("acks", "all", "enable.idempotence", "true", "isolation.level", "read_committed",
                    "max.in.flight.requests.per.connection", "5"),
            new Comparison.Contract(
                    Set.of("acked", "readable", "end-offset", "physical-scan", "logical-order"),
                    Map.of("acked", "10", "readable", String.join(",", ACKED_VALUES), "end-offset", "10",
                            "physical-scan", "complete=true;unique=ESTABLISHED;no-loss=ESTABLISHED",
                            "logical-order", "ESTABLISHED")),
            RealKafkaDifferentialTest::ackedDurable);

    private static final Scenario TRANSACTION_VISIBILITY = new Scenario(
            "txn.commit-abort-visibility", "conformance-txn-topic",
            Map.of("acks", "all", "enable.idempotence", "true", "transactional.id", "conformance-txn",
                    "isolation.level", "read_committed"),
            new Comparison.Contract(
                    Set.of("committed-visible", "physical-append", "scan-complete"),
                    Map.of("committed-visible", "a1,a2,c1", "physical-append", "a1,a2,b1,b2,c1",
                            "scan-complete", "committed=true;physical=true")),
            RealKafkaDifferentialTest::transactionVisibility);

    // The reference and the sidecar are started on first use, inside the run of the side that needs them, so that a
    // container that does not start or a sidecar that does not launch is that side's INFRASTRUCTURE_ERROR record and
    // the comparison still writes its structured result. A failure is remembered, not retried: the second scenario
    // reports the same cause at once.
    private static RealKafkaFixture reference;
    private static RuntimeException referenceFailure;
    private static SidecarProcess sidecar;
    private static RuntimeException sidecarFailure;

    private static synchronized RealKafkaFixture reference() {
        if (referenceFailure != null) {
            throw referenceFailure;
        }
        if (reference == null) {
            try {
                reference = RealKafkaFixture.start();
            } catch (RuntimeException e) {
                referenceFailure = new IllegalStateException("the real-Kafka reference did not start", e);
                throw referenceFailure;
            }
        }
        return reference;
    }

    private static synchronized SidecarProcess sidecar() {
        if (sidecarFailure != null) {
            throw sidecarFailure;
        }
        if (sidecar == null) {
            try {
                sidecar = new SidecarProcess(0);
            } catch (RuntimeException e) {
                sidecarFailure = new IllegalStateException("the kfake sidecar did not start", e);
                throw sidecarFailure;
            }
        }
        return sidecar;
    }

    @AfterAll
    static synchronized void stop() {
        if (sidecar != null) {
            sidecar.close();
        }
        if (reference != null) {
            reference.close();
        }
    }

    @Test
    void theAcknowledgedRecordsAreDurableAndReadableOnceInOrderOnBothSides() {
        compare(ACKED_DURABLE);
    }

    @Test
    void committedTransactionalRecordsAreVisibleAnAbortedOneIsNotAndThePhysicalLogHoldsAllOnBothSides() {
        compare(TRANSACTION_VISIBILITY);
    }

    private static void compare(Scenario scenario) {
        RunRecord referenceRun = runReference(scenario);
        RunRecord subjectRun = runSubject(scenario);
        Comparison.Result result = Comparison.compare(referenceRun, subjectRun, scenario.contract());
        // written whatever happened: a reference that could not run, a divergence and a conformance all leave their evidence
        Path written = ConformanceReport.write(Path.of("build", "conformance"), referenceRun, subjectRun, result);
        assertThat(result.conforms())
                .as("%s: fidelity %s (%s): %s; the structured result is %s", scenario.id(), result.fidelity().label(),
                        result.cause(), result.details(), written)
                .isTrue();
    }

    private static Provenance provenance(Scenario scenario, String backend, String backendVersion, String effectiveProfile) {
        return new Provenance(System.getProperty("kestrel.version", "unknown"), backend, backendVersion, RELEASE,
                effectiveProfile, "kafka-clients", KafkaClientsFixture.version(), scenario.clientConfig());
    }

    private static SideRunner.Identity identity(Role role, Scenario scenario) {
        return new SideRunner.Identity(role, scenario.id(), "default", "none", FaultEvidence.NOT_REQUIRED);
    }

    private static RunRecord runReference(Scenario scenario) {
        return SideRunner.run(identity(Role.REFERENCE, scenario),
                () -> provenance(scenario, "apache-kafka", RealKafkaFixture.IMAGE, reference().effectiveProfile()),
                () -> {
                    createTopic(reference().bootstrapServers(), scenario.topic());
                    return scenario.workload().apply(reference().bootstrapServers());
                });
    }

    private static RunRecord runSubject(Scenario scenario) {
        ClusterSpecification spec = new ClusterSpecification(1, List.of(new TopicSpec(scenario.topic(), 1)), KafkaTarget.of(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR));
        ClusterSession[] opened = new ClusterSession[1];
        return SideRunner.run(identity(Role.SUBJECT, scenario),
                () -> {
                    // the sidecar and the session are part of the subject's run: failing here is a record, not a lost report
                    opened[0] = GrpcClusterBackend.connect(sidecar().channel()).start(spec);
                    return provenance(scenario, "kfake", "kestrel-kfake " + System.getProperty("kestrel.version", "unknown"),
                            "kfake; effective=" + opened[0].effectiveCompatibility().map(Object::toString).orElse("unreported"));
                },
                () -> scenario.workload().apply(KafkaTraffic.bootstrap(opened[0])),
                // closing is an RPC and can fail with the backend: it belongs to the side's record, not after it
                () -> {
                    if (opened[0] != null) {
                        opened[0].close();
                    }
                });
    }

    private static void createTopic(String bootstrap, String topic) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (Admin admin = Admin.create(config)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("could not create the topic on the reference", e);
        }
    }

    private static Properties producerConfig(String bootstrap) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return config;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(ConsumerRecord<byte[], byte[]> record) {
        return new String(record.value(), StandardCharsets.UTF_8);
    }

    private static long endOffset(String bootstrap, String topic) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        TopicPartition partition = new TopicPartition(topic, 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            return consumer.endOffsets(List.of(partition)).get(partition);
        }
    }

    private static PhysicalLogScan.Result scan(String bootstrap, String topic, long end, PhysicalLogScan.Isolation isolation) {
        return PhysicalLogScan.scan(bootstrap, isolation, List.of(new PhysicalLogScan.Range(topic, 0, 0, end)),
                RealKafkaDifferentialTest::text, Duration.ofSeconds(30));
    }

    private static String values(PhysicalLogScan.Result scan) {
        return String.join(",", scan.entries().stream().map(PhysicalLogScan.Entry::logicalId).toList());
    }

    // ---- produce.acked-durable ----

    private static Map<String, String> ackedDurable(String bootstrap) {
        String topic = ACKED_DURABLE.topic();
        int records = 10;
        int acked = 0;
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerConfig(bootstrap))) {
            for (int i = 0; i < records; i++) {
                producer.send(new ProducerRecord<>(topic, 0, null, bytes("v" + i))).get(30, TimeUnit.SECONDS);
                acked++;
            }
        } catch (InterruptedException | ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("the producer was not acknowledged for every record", e);
        }
        long end = endOffset(bootstrap, topic);
        List<String> expected = java.util.stream.IntStream.range(0, records).mapToObj(i -> "v" + i).toList();
        PhysicalLogScan.Result committed = scan(bootstrap, topic, end, PhysicalLogScan.Isolation.COMMITTED_VISIBILITY);
        PhysicalLogScan.Result physical = scan(bootstrap, topic, end, PhysicalLogScan.Isolation.PHYSICAL_APPEND);
        Map<String, String> observed = new LinkedHashMap<>();
        observed.put("acked", Integer.toString(acked));
        observed.put("readable", values(committed));
        observed.put("end-offset", Long.toString(end));
        observed.put("physical-scan", "complete=" + physical.complete() + ";unique=" + physical.uniqueness()
                + ";no-loss=" + physical.noLoss(expected));
        // the records were appended in the order they were sent, not merely returned at increasing offsets
        observed.put("logical-order", physical.logicalOrder(topic, 0, expected).toString());
        return observed;
    }

    // ---- txn.commit-abort-visibility ----

    private static Map<String, String> transactionVisibility(String bootstrap) {
        String topic = TRANSACTION_VISIBILITY.topic();
        Properties config = producerConfig(bootstrap);
        config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "conformance-txn");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            producer.initTransactions();
            transaction(producer, topic, List.of("a1", "a2"), true);
            transaction(producer, topic, List.of("b1", "b2"), false);
            transaction(producer, topic, List.of("c1"), true);
        }
        long end = endOffset(bootstrap, topic);
        PhysicalLogScan.Result committed = scan(bootstrap, topic, end, PhysicalLogScan.Isolation.COMMITTED_VISIBILITY);
        PhysicalLogScan.Result physical = scan(bootstrap, topic, end, PhysicalLogScan.Isolation.PHYSICAL_APPEND);
        Map<String, String> observed = new LinkedHashMap<>();
        observed.put("committed-visible", values(committed));
        observed.put("physical-append", values(physical));
        observed.put("scan-complete", "committed=" + committed.complete() + ";physical=" + physical.complete());
        return observed;
    }

    private static void transaction(KafkaProducer<byte[], byte[]> producer, String topic, List<String> values, boolean commit) {
        producer.beginTransaction();
        try {
            for (String value : values) {
                producer.send(new ProducerRecord<>(topic, 0, null, bytes(value))).get(30, TimeUnit.SECONDS);
            }
        } catch (InterruptedException | ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("a transactional send failed", e);
        }
        if (commit) {
            producer.commitTransaction();
        } else {
            producer.abortTransaction();
        }
    }
}
