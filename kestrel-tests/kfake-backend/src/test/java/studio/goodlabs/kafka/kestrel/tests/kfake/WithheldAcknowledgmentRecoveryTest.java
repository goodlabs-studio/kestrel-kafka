// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.contract.ObservationProbe;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.RequestView;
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
 * Variant {@code withhold-before-send} of the lost-acknowledgment scenario (#299, RK-05k): the broker applies a
 * Produce and its genuine response is <em>withheld</em> at {@code BEFORE_SEND} instead of the connection being
 * closed, so the producer's own request timeout is what ends the exchange. The existing
 * {@link LostAcknowledgmentRecoveryTest} covers the other variant, a disconnect after apply. Both express the same
 * invariant (an idempotent, retrying producer recovers, and the log holds the record once); what differs is the
 * stimulus and the events that prove it.
 *
 * <p>This is the contract the real-Kafka differential runs against Apache Kafka through the interposer, so it
 * asserts only what the recorded events and the independent log read establish, never the client's word.
 */
class WithheldAcknowledgmentRecoveryTest {

    private static final String TOPIC = "contract-topic";

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7));

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    private static KafkaProducer<byte[], byte[]> idempotentProducer(ClusterSession session) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
        // The bound that ends the withheld exchange; real time only bounds the test, the assertions wait on events.
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return new KafkaProducer<>(config);
    }

    @Test
    void anIdempotentProducerRecoversFromAWithheldAcknowledgmentAndTheLogHoldsTheRecordOnce() throws Exception {
        FaultRule withhold = new FaultRule(
                new RuleId("withhold-ack"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_SEND,
                new RuleAction.WithholdResponse());

        try (ClusterSession session = GrpcClusterBackend.connect(sidecar.channel()).start(SPEC);
                KafkaTraffic traffic = new KafkaTraffic(sidecar);
                KafkaProducer<byte[], byte[]> producer = idempotentProducer(session)) {
            session.faults().arm(withhold);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            RecordMetadata acknowledged = producer.send(new ProducerRecord<>(TOPIC, 0, null, "once".getBytes()))
                    .get(30, TimeUnit.SECONDS);

            // 1. The genuine response was withheld, as positive evidence and not an inference from silence.
            ScenarioEvent.ResponseWithheld withheld = probe.awaitFirst(ScenarioEvent.ResponseWithheld.class, Duration.ofSeconds(10))
                    .orElseThrow(() -> new AssertionError("the response was never recorded as withheld"));
            ScenarioEvent.ResponseReleased discarded = probe.awaitFirst(
                            ScenarioEvent.ResponseReleased.class,
                            r -> r.requestId().equals(withheld.requestId()),
                            Duration.ofSeconds(10))
                    .orElseThrow(() -> new AssertionError("the withheld response never reached a resolution"));
            assertThat(discarded.state()).as("the lost connection discards it; nothing is written").isEqualTo(HoldState.DISCARDED);
            assertThat(discarded.causedBy()).isEqualTo(Optional.of(withheld.eventId()));

            // 2. Applied exactly once despite the retry, read independently of the producer.
            assertThat(traffic.recordsInLog(session)).as("the retry of an applied request is deduplicated").isEqualTo(1);
            assertThat(acknowledged.offset()).as("the producer's acknowledged offset is the logged one").isZero();

            // 3. The trace: the withheld request was never answered, and the retry (a different request carrying the
            // same producer id, epoch and base sequence) was.
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, Duration.ofSeconds(10))).isTrue();
            EventTrace trace = EventTrace.snapshot(probe.events());
            RequestView lost = trace.request(withheld.requestId()).orElseThrow();
            assertThat(lost.neverAnswered()).as("a withheld response is never written").contains(true);
            RequestView retry = trace.requests(studio.goodlabs.kafka.kestrel.domain.event.RequestFilter.any().api(KnownKafkaIds.PRODUCE))
                    .stream()
                    .filter(v -> !v.request().requestId().equals(withheld.requestId()) && v.answered())
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("the retried Produce was never acknowledged"));
            ProducerIdentity lostIdentity = lost.request().producer().orElseThrow();
            ProducerIdentity retryIdentity = retry.request().producer().orElseThrow();
            assertThat(lostIdentity.declared()).as("an idempotent producer declares its identity").isTrue();
            assertThat(retryIdentity.producerId()).isEqualTo(lostIdentity.producerId());
            assertThat(retryIdentity.producerEpoch()).isEqualTo(lostIdentity.producerEpoch());
            assertThat(retryIdentity.batches()).as("the same batch at the same base sequence").isEqualTo(lostIdentity.batches());

            // 4. The producer can make subsequent progress.
            RecordMetadata next = producer.send(new ProducerRecord<>(TOPIC, 0, null, "next".getBytes()))
                    .get(30, TimeUnit.SECONDS);
            assertThat(next.offset()).isEqualTo(acknowledged.offset() + 1);
            assertThat(traffic.recordsInLog(session)).isEqualTo(2);
        }
    }
}
