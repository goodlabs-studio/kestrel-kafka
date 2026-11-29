// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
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
import studio.goodlabs.kafka.kestrel.conformance.Comparison;
import studio.goodlabs.kafka.kestrel.conformance.ConformanceReport;
import studio.goodlabs.kafka.kestrel.conformance.FidelityClass;
import studio.goodlabs.kafka.kestrel.conformance.LostAckRetry;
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
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * The differential comparison of {@code produce.lost-ack-retry}, variant {@code withhold-before-send} (#299, ADR-0009,
 * ADR-0021): the same workload, written once, against Apache Kafka 3.9.0 through the interposer of the real Kafka backend
 * and against the production kfake backend. The fault is armed and observed through the ports of the application on both
 * sides; what Kafka stored is read by a client of its own on a listener no rule can see, never from either backend.
 *
 * <p>Opt-in ({@code real-kafka}, {@code ./gradlew :kestrel-tests:kfake-backend:realKafkaConformance}); it fails, never
 * skips, without Docker. The structured result is written under {@code build/conformance} whatever happened.
 */
@Tag("real-kafka")
class LostAckRetryDifferentialTest {

    private static final String RELEASE = "3.9.0";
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

    private static FaultRule withholdFirstProduce() {
        return new FaultRule(new RuleId("lost-ack"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, LostAckRetry.TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse());
    }

    private static FaultRule disconnectFirstProduceBeforeApply() {
        return new FaultRule(new RuleId("wrong-phase"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, LostAckRetry.TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY, new RuleAction.DisconnectConnection());
    }

    @Test
    void anIdempotentProducerRecoversFromAWithheldAcknowledgmentAndTheLogHoldsTheRecordOnceOnBothSides() {
        RunRecord reference = runReference(withholdFirstProduce());
        RunRecord subject = runSubject(withholdFirstProduce());

        Comparison.Result result = Comparison.compare(reference, subject, LostAckRetry.contract());
        Path written = ConformanceReport.write(Path.of("build", "conformance"), reference, subject, result);

        assertThat(result.fidelity())
                .as("%s [%s]: %s (%s); the structured result is %s", LostAckRetry.SCENARIO, LostAckRetry.VARIANT, result.cause(),
                        result.details(), written)
                .isIn(FidelityClass.REPRODUCED, FidelityClass.SEMANTICALLY_EQUIVALENT);
    }

    @Test
    void aFaultAtTheWrongPhaseOnRealKafkaIsNotShownAsALostAcknowledgment() {
        // RK-N2 against real infrastructure: the connection is cut before the request is forwarded. The producer still
        // recovers and the log still holds the record once, but no response was ever withheld, so the fault the scenario
        // requires is not established and no comparison may pass on it.
        RunRecord reference = runReference(disconnectFirstProduceBeforeApply());

        assertThat(reference.faultEvidence()).isEqualTo(FaultEvidence.NOT_ESTABLISHED);
        assertThat(reference.observables()).containsEntry("end-offset", "2").containsEntry("log-values", "once,next");
        assertThat(reference.observables()).containsEntry("ack-withheld-never-written", "false");
        Comparison.Result result = Comparison.compare(reference, runSubjectRecordOf(reference), LostAckRetry.contract());
        assertThat(result.conforms()).isFalse();
    }

    /** A subject that would agree with the reference on everything it shows: the wrong phase must still not conform. */
    private static RunRecord runSubjectRecordOf(RunRecord reference) {
        return new RunRecord(Role.SUBJECT, reference.provenance(), reference.scenarioId(), reference.variant(),
                reference.outcome(), reference.traceComplete(), reference.faultEvidence(), reference.mechanism(),
                reference.observables());
    }

    // ---- the two sides ----

    private static RunRecord runReference(FaultRule rule) {
        ClusterBackend backend = new RealKafkaBackendProvider().create(Map.of("provisioner", "managed"));
        ClusterSession[] opened = new ClusterSession[1];
        return SideRunner.runObserved(identity(Role.REFERENCE),
                () -> {
                    opened[0] = backend.start(spec());
                    return provenance("apache-kafka", ManagedKafkaProvisioner.DEFAULT_IMAGE + " via the kestrel interposer",
                            RealKafkaSessions.kafkaRelease(opened[0]), RealKafkaSessions.effectiveProfile(opened[0]));
                },
                () -> workload(opened[0], RealKafkaSessions.witnessBootstrap(opened[0]),
                        () -> RealKafkaSessions.lastRecordedSequence(opened[0]), rule),
                () -> close(opened[0]));
    }

    private static RunRecord runSubject(FaultRule rule) {
        ClusterSession[] opened = new ClusterSession[1];
        return SideRunner.runObserved(identity(Role.SUBJECT),
                () -> {
                    opened[0] = GrpcClusterBackend.connect(sidecar().channel()).start(spec());
                    return provenance("kfake", "kestrel-kfake " + System.getProperty("kestrel.version", "unknown"), RELEASE,
                            "kfake; effective=" + opened[0].effectiveCompatibility().map(Object::toString).orElse("unreported"));
                },
                // kfake has one listener and no interposer: the scan is a client of its own, never a question put to the backend
                () -> workload(opened[0], KafkaTraffic.bootstrap(opened[0]),
                        () -> sidecar().lastRecordedSequence(opened[0].id().value()), rule),
                () -> close(opened[0]));
    }

    private static void close(ClusterSession session) {
        if (session != null) {
            session.close();
        }
    }

    private static ClusterSpecification spec() {
        return new ClusterSpecification(1, List.of(new TopicSpec(LostAckRetry.TOPIC, 1)), KafkaTarget.of(3, 9));
    }

    private static SideRunner.Identity identity(Role role) {
        return new SideRunner.Identity(role, LostAckRetry.SCENARIO, LostAckRetry.VARIANT, LostAckRetry.MECHANISM,
                FaultEvidence.NOT_ESTABLISHED);
    }

    private static Provenance provenance(String backend, String backendVersion, String release, String profile) {
        return new Provenance(System.getProperty("kestrel.version", "unknown"), backend, backendVersion, release, profile,
                "kafka-clients", org.apache.kafka.common.utils.AppInfoParser.getVersion(), LostAckRetry.clientConfig());
    }

    // ---- the workload, written once ----

    /**
     * Arms the fault through the ports, runs an idempotent producer through the session's own endpoint, and reads what Kafka
     * stored on {@code witnessBootstrap}. Every fact comes from the events, the producer's callbacks or that scan.
     */
    private static SideRunner.Executed workload(ClusterSession session, String witnessBootstrap, LongSupplier lastRecorded, FaultRule rule) {
        long initialEnd = endOffset(witnessBootstrap);
        session.faults().arm(rule);
        ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

        List<Long> acked = new ArrayList<>();
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerConfig(KafkaTraffic.bootstrap(session)))) {
            RecordMetadata first = producer.send(new ProducerRecord<>(LostAckRetry.TOPIC, 0, null, bytes(LostAckRetry.VALUES.get(0))))
                    .get(BOUND.toSeconds(), TimeUnit.SECONDS);
            acked.add(first.offset());
            RecordMetadata next = producer.send(new ProducerRecord<>(LostAckRetry.TOPIC, 0, null, bytes(LostAckRetry.VALUES.get(1))))
                    .get(BOUND.toSeconds(), TimeUnit.SECONDS);
            acked.add(next.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("the producer did not recover and was not acknowledged for every record", e);
        }

        // Everything the producer's two sends caused is recorded once the sequence reaches the last one recorded.
        boolean eventsComplete = probe.awaitSequence(lastRecorded.getAsLong(), BOUND);
        List<ScenarioEvent> events = probe.events();
        long end = endOffset(witnessBootstrap);
        PhysicalLogScan.Result scan = PhysicalLogScan.scan(witnessBootstrap, PhysicalLogScan.Isolation.PHYSICAL_APPEND,
                List.of(new PhysicalLogScan.Range(LostAckRetry.TOPIC, 0, initialEnd, end)),
                record -> new String(record.value(), StandardCharsets.UTF_8), BOUND);
        return LostAckRetry.observe(facts(events, acked, initialEnd, end, scan, eventsComplete));
    }

    private static LostAckRetry.Facts facts(
            List<ScenarioEvent> events, List<Long> acked, long initialEnd, long end, PhysicalLogScan.Result scan, boolean eventsComplete) {
        List<ScenarioEvent.RequestObserved> produces = events.stream()
                .filter(e -> e instanceof ScenarioEvent.RequestObserved)
                .map(e -> (ScenarioEvent.RequestObserved) e)
                .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                .toList();
        Optional<ScenarioEvent.RequestObserved> firstProduce = produces.stream().findFirst();
        boolean idempotent = firstProduce.flatMap(ScenarioEvent.RequestObserved::producer).map(ProducerIdentity::declared).orElse(false);
        Optional<ScenarioEvent.ResponseWithheld> withheld = events.stream()
                .filter(e -> e instanceof ScenarioEvent.ResponseWithheld).map(e -> (ScenarioEvent.ResponseWithheld) e).findFirst();
        boolean neverWritten = withheld.isPresent() && events.stream().noneMatch(e -> e instanceof ScenarioEvent.ResponseWritten w
                && w.requestId().equals(withheld.get().requestId()));
        Optional<ProducerIdentity> firstIdentity = firstProduce.flatMap(ScenarioEvent.RequestObserved::producer);
        boolean retried = false;
        boolean sameIdentity = false;
        for (ScenarioEvent.RequestObserved candidate : produces.stream().skip(1).toList()) {
            boolean answered = events.stream().anyMatch(e -> e instanceof ScenarioEvent.ResponseWritten w
                    && w.requestId().equals(candidate.requestId()));
            if (answered && candidate.producer().isPresent() && firstIdentity.isPresent()) {
                ProducerIdentity retry = candidate.producer().get();
                ProducerIdentity original = firstIdentity.get();
                if (retry.declared() && retry.producerId() == original.producerId()
                        && retry.producerEpoch() == original.producerEpoch() && retry.batches().equals(original.batches())) {
                    retried = true;
                    sameIdentity = true;
                    break;
                }
            }
        }
        boolean progressed = acked.size() == LostAckRetry.VALUES.size();
        return new LostAckRetry.Facts(idempotent, withheld.isPresent(), neverWritten, retried, sameIdentity, acked, progressed,
                initialEnd, end, scan, eventsComplete);
    }

    private static Properties producerConfig(String bootstrap) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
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
        TopicPartition partition = new TopicPartition(LostAckRetry.TOPIC, 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            return consumer.endOffsets(List.of(partition)).get(partition);
        }
    }
}
