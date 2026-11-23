package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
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
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.conformance.Comparison;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan;
import studio.goodlabs.kafka.kestrel.conformance.ConformanceReport;
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.FaultEvidence;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Outcome;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Provenance;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Role;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * The first differential comparison of ADR-0009 (#26): one workload, written once, is run against the real Apache Kafka
 * reference and against the production kfake backend, and the two are compared on what a client can see.
 *
 * <p>The scenario is {@code produce.acked-durable}: an idempotent producer with {@code acks=all} sends ten records and is
 * acknowledged for each, and an independent {@code read_committed} consumer then reads the partition from its
 * beginning. The workload's own client is the witness on both sides; neither backend is asked what it holds.
 *
 * <p>Docker-dependent, so it is tagged {@code real-kafka}, excluded from {@code test} and {@code build}, and run by
 * {@code ./gradlew :kestrel-tests:kfake-backend:realKafkaConformance}. It fails, never skips, without Docker. The
 * structured result is written under {@code build/conformance} on a pass and on a failure.
 */
@Tag("real-kafka")
class RealKafkaDifferentialTest {

    private static final String SCENARIO = "produce.acked-durable";
    private static final String TOPIC = "conformance-topic";
    private static final int RECORDS = 10;
    private static final String RELEASE = "3.9.0";
    private static final Comparison.Contract CONTRACT = new Comparison.Contract(
            Set.of("acked", "readable", "end-offset", "physical-scan"),
            Map.of("acked", "10", "readable", "v0,v1,v2,v3,v4,v5,v6,v7,v8,v9", "end-offset", "10",
                    "physical-scan", "complete=true;unique=ESTABLISHED;no-loss=ESTABLISHED"));
    private static final Map<String, String> CLIENT_CONFIG = Map.of(
            "acks", "all", "enable.idempotence", "true", "isolation.level", "read_committed", "max.in.flight.requests.per.connection", "5");

    private static SidecarProcess sidecar;
    private static RealKafkaFixture reference;

    @BeforeAll
    static void start() {
        reference = RealKafkaFixture.start();
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        if (sidecar != null) {
            sidecar.close();
        }
        if (reference != null) {
            reference.close();
        }
    }

    @Test
    void theAcknowledgedRecordsAreDurableAndReadableOnceInOrderOnBothSides() {
        RunRecord referenceRun = runReference();
        RunRecord subjectRun = runSubject();
        Comparison.Result result = Comparison.compare(referenceRun, subjectRun, CONTRACT);
        Path written = ConformanceReport.write(Path.of("build", "conformance"), referenceRun, subjectRun, result);

        assertThat(result.conforms())
                .as("fidelity %s (%s): %s; the structured result is %s", result.fidelity().label(), result.cause(), result.details(), written)
                .isTrue();
        assertThat(referenceRun.observables().get("acked")).isEqualTo(Integer.toString(RECORDS));
    }

    private static Provenance provenance(String backend, String backendVersion, String effectiveProfile) {
        return new Provenance(System.getProperty("kestrel.version", "unknown"), backend, backendVersion, RELEASE,
                effectiveProfile, "kafka-clients", org.apache.kafka.common.utils.AppInfoParser.getVersion(), CLIENT_CONFIG);
    }

    private static RunRecord runReference() {
        Provenance provenance = provenance("apache-kafka", RealKafkaFixture.IMAGE, reference.effectiveProfile());
        createTopic(reference.bootstrapServers());
        return record(Role.REFERENCE, provenance, workload(reference.bootstrapServers()));
    }

    private static RunRecord runSubject() {
        ClusterSpecification spec = new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 9));
        try (ClusterSession session = GrpcClusterBackend.connect(sidecar.channel()).start(spec)) {
            String profile = "kfake; effective=" + session.effectiveCompatibility().map(Object::toString).orElse("unreported");
            Provenance provenance = provenance("kfake", "kestrel-kfake " + System.getProperty("kestrel.version", "unknown"), profile);
            return record(Role.SUBJECT, provenance, workload(KafkaTraffic.bootstrap(session)));
        }
    }

    private static RunRecord record(Role role, Provenance provenance, Map<String, String> observed) {
        return new RunRecord(role, provenance, SCENARIO, "default", Outcome.PASSED, true, FaultEvidence.NOT_REQUIRED, "none", observed);
    }

    private static void createTopic(String bootstrap) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (Admin admin = Admin.create(config)) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("could not create the topic on the reference", e);
        }
    }

    /** The workload, identical on both sides: produce, wait for every acknowledgment, then read independently. */
    private static Map<String, String> workload(String bootstrap) {
        Properties producerConfig = new Properties();
        producerConfig.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        producerConfig.put(ProducerConfig.ACKS_CONFIG, "all");
        producerConfig.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        int acked = 0;
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerConfig)) {
            for (int i = 0; i < RECORDS; i++) {
                producer.send(new ProducerRecord<>(TOPIC, 0, null, ("v" + i).getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS);
                acked++;
            }
        } catch (InterruptedException | ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("the producer was not acknowledged for every record", e);
        }

        Properties consumerConfig = new Properties();
        consumerConfig.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consumerConfig.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerConfig.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerConfig.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consumerConfig.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<String> readable = new ArrayList<>();
        long end;
        TopicPartition partition = new TopicPartition(TOPIC, 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerConfig)) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (readable.size() < RECORDS && System.nanoTime() < deadline) {
                for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(500))) {
                    readable.add(new String(r.value(), StandardCharsets.UTF_8));
                }
            }
            end = consumer.endOffsets(List.of(partition)).get(partition);
        }
        Map<String, String> observed = new LinkedHashMap<>();
        observed.put("acked", Integer.toString(acked));
        observed.put("readable", String.join(",", readable));
        observed.put("end-offset", Long.toString(end));
        // The independent witness of the log itself: a bounded scan of exactly [0, end), complete or not said out loud.
        PhysicalLogScan.Result scan = PhysicalLogScan.scan(bootstrap, PhysicalLogScan.Isolation.PHYSICAL_APPEND,
                List.of(new PhysicalLogScan.Range(TOPIC, 0, 0, end)), r -> new String(r.value(), StandardCharsets.UTF_8), Duration.ofSeconds(30));
        observed.put("physical-scan", "complete=" + scan.complete() + ";unique=" + scan.uniqueness()
                + ";no-loss=" + scan.noLoss(java.util.stream.IntStream.range(0, RECORDS).mapToObj(i -> "v" + i).toList()));
        return observed;
    }
}
