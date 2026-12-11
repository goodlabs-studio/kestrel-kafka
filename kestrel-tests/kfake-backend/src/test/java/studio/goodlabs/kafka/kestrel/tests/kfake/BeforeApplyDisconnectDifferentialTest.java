// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaBackendProvider;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaSessions;
import studio.goodlabs.kafka.kestrel.backends.kafka.managed.ManagedKafkaProvisioner;
import studio.goodlabs.kafka.kestrel.conformance.BeforeApplyDisconnect;
import studio.goodlabs.kafka.kestrel.conformance.Comparison;
import studio.goodlabs.kafka.kestrel.conformance.ConformanceReport;
import studio.goodlabs.kafka.kestrel.conformance.FidelityClass;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.FaultEvidence;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Provenance;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Role;
import studio.goodlabs.kafka.kestrel.conformance.SideRunner;
import studio.goodlabs.kafka.kestrel.contract.ObservationProbe;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.fixture.kafka.KafkaClientsFixture;
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;

/**
 * RK-07: {@code produce.before-apply-disconnect} against real Apache Kafka 3.9.2 through the interposer and against kfake
 * (#299, ADR-0009, ADR-0021). A producer that does not retry is cut off before its Produce is applied: it is told the send
 * failed, the log read on a listener no rule can see still holds nothing, and the next send succeeds. Opt-in
 * ({@code real-kafka}); it fails, never skips, without Docker.
 */
@Tag("real-kafka")
class BeforeApplyDisconnectDifferentialTest {

    private static final String RELEASE = RealKafkaFixture.RELEASE;
    private static final Duration BOUND = Duration.ofSeconds(30);

    private static SidecarProcess sidecar;

    private static synchronized SidecarProcess sidecar() {
        if (sidecar == null) {
            sidecar = new SidecarProcess(0);
        }
        return sidecar;
    }

    @AfterAll
    static synchronized void stop() {
        if (sidecar != null) {
            sidecar.close();
        }
    }

    @Test
    void aProduceCutBeforeItIsAppliedLeavesTheLogEmptyTheProducerToldAndTheNextSendServedOnBothSides() {
        RunRecord reference = runReference();
        RunRecord subject = runSubject();

        Comparison.Result result = Comparison.compare(reference, subject, BeforeApplyDisconnect.contract());
        Path written = ConformanceReport.write(Path.of("build", "conformance"), reference, subject, result);

        assertThat(result.fidelity())
                .as("%s: %s (%s); the structured result is %s", BeforeApplyDisconnect.SCENARIO, result.cause(), result.details(), written)
                .isIn(FidelityClass.REPRODUCED, FidelityClass.SEMANTICALLY_EQUIVALENT);
    }

    private static FaultRule rule() {
        return new FaultRule(new RuleId("cut-before-apply"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, BeforeApplyDisconnect.TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY, new RuleAction.DisconnectConnection());
    }

    private static RunRecord runReference() {
        ClusterBackend backend = new RealKafkaBackendProvider().create(RealKafkaFixture.managedOptions(Map.of()));
        ClusterSession[] opened = new ClusterSession[1];
        return SideRunner.runObserved(identity(Role.REFERENCE),
                () -> {
                    opened[0] = backend.start(spec());
                    return provenance("apache-kafka", RealKafkaFixture.IMAGE + " via the kestrel interposer",
                            RealKafkaSessions.kafkaRelease(opened[0]), RealKafkaSessions.effectiveProfile(opened[0]));
                },
                () -> workload(opened[0], RealKafkaSessions.witnessBootstrap(opened[0]), () -> RealKafkaSessions.lastRecordedSequence(opened[0])),
                () -> close(opened[0]));
    }

    private static RunRecord runSubject() {
        ClusterSession[] opened = new ClusterSession[1];
        return SideRunner.runObserved(identity(Role.SUBJECT),
                () -> {
                    opened[0] = GrpcClusterBackend.connect(sidecar().channel()).start(spec());
                    return provenance("kfake", "kestrel-kfake " + System.getProperty("kestrel.version", "unknown"), RELEASE,
                            "kfake; effective=" + opened[0].effectiveCompatibility().map(Object::toString).orElse("unreported"));
                },
                () -> workload(opened[0], KafkaTraffic.bootstrap(opened[0]), () -> sidecar().lastRecordedSequence(opened[0].id().value())),
                () -> close(opened[0]));
    }

    private static void close(ClusterSession session) {
        if (session != null) {
            session.close();
        }
    }

    private static ClusterSpecification spec() {
        return new ClusterSpecification(1, List.of(new TopicSpec(BeforeApplyDisconnect.TOPIC, 1)), KafkaTarget.of(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR));
    }

    private static SideRunner.Identity identity(Role role) {
        return new SideRunner.Identity(role, BeforeApplyDisconnect.SCENARIO, BeforeApplyDisconnect.VARIANT, BeforeApplyDisconnect.MECHANISM,
                FaultEvidence.NOT_ESTABLISHED);
    }

    private static Provenance provenance(String backend, String backendVersion, String release, String profile) {
        return new Provenance(System.getProperty("kestrel.version", "unknown"), backend, backendVersion, release, profile,
                "kafka-clients", KafkaClientsFixture.version(), BeforeApplyDisconnect.clientConfig());
    }

    private static SideRunner.Executed workload(ClusterSession session, String witnessBootstrap, LongSupplier lastRecorded) {
        session.faults().arm(rule());
        ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

        boolean told = false;
        long recovered;
        long endAfterFault;
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerConfig(KafkaTraffic.bootstrap(session)))) {
            try {
                producer.send(new ProducerRecord<>(BeforeApplyDisconnect.TOPIC, 0, null, bytes("dropped"))).get(BOUND.toSeconds(), TimeUnit.SECONDS);
            } catch (ExecutionException failed) {
                told = true;
            } catch (java.util.concurrent.TimeoutException e) {
                throw new IllegalStateException("the producer was neither told of a failure nor acknowledged", e);
            }
            // The fault is recorded before anything else is sent; the log is read now, on a listener no rule can see.
            boolean faultRecorded = probe.awaitFirst(ScenarioEvent.ConnectionClosed.class, c -> c.reason() == ConnectionCloseReason.FAULT, BOUND).isPresent();
            if (!faultRecorded) {
                throw new IllegalStateException("the cut was not recorded as a close by a fault");
            }
            endAfterFault = endOffset(witnessBootstrap);
            recovered = producer.send(new ProducerRecord<>(BeforeApplyDisconnect.TOPIC, 0, null, bytes("recovered")))
                    .get(BOUND.toSeconds(), TimeUnit.SECONDS).offset();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("the producer did not recover after the cut", e);
        }

        boolean eventsComplete = probe.awaitSequence(lastRecorded.getAsLong(), BOUND);
        List<ScenarioEvent> events = probe.events();
        long end = endOffset(witnessBootstrap);
        PhysicalLogScan.Result scan = PhysicalLogScan.scan(witnessBootstrap, PhysicalLogScan.Isolation.PHYSICAL_APPEND,
                List.of(new PhysicalLogScan.Range(BeforeApplyDisconnect.TOPIC, 0, 0, end)),
                record -> new String(record.value(), StandardCharsets.UTF_8), BOUND);

        Optional<ScenarioEvent.FaultApplied> applied = events.stream().filter(e -> e instanceof ScenarioEvent.FaultApplied)
                .map(e -> (ScenarioEvent.FaultApplied) e).findFirst();
        boolean beforeApply = applied.isPresent() && applied.get().phase() == RequestPhase.BEFORE_APPLY;
        boolean closedByIt = applied.isPresent() && events.stream().anyMatch(e -> e instanceof ScenarioEvent.ConnectionClosed c
                && c.reason() == ConnectionCloseReason.FAULT && c.causedBy().equals(Optional.of(applied.get().eventId())));
        boolean neverAnswered = applied.isPresent() && events.stream().noneMatch(e -> e instanceof ScenarioEvent.ResponseWritten w
                && w.requestId().equals(applied.get().requestId()));
        return BeforeApplyDisconnect.observe(new BeforeApplyDisconnect.Facts(beforeApply, closedByIt, neverAnswered, told,
                endAfterFault, recovered, end, scan, eventsComplete));
    }

    private static Properties producerConfig(String bootstrap) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        config.put(ProducerConfig.RETRIES_CONFIG, 0);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return config;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static long endOffset(String bootstrap) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        TopicPartition partition = new TopicPartition(BeforeApplyDisconnect.TOPIC, 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            return consumer.endOffsets(List.of(partition)).get(partition);
        }
    }
}
