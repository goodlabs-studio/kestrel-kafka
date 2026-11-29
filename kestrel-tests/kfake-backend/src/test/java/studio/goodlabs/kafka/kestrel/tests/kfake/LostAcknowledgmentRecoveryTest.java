// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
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
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.RequestFilter;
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
 * The scenario the transport layer exists for (#45): the broker applies a Produce and the
 * acknowledgment never reaches the client. An unmodified Apache Kafka producer that retries and is
 * idempotent must recover, and the log must hold the record once. The same events that describe the
 * loss are what a scenario asserts on, so they are checked here from the producer's own run:
 *
 * <ol>
 *   <li>the request was applied (the log is read through a Kafka client);
 *   <li>the response never reached the client (the fault and the close are recorded, and that request
 *       has no {@code ResponseWritten});
 *   <li>the client retried (a second Produce was observed and acknowledged);
 *   <li>and the observations describe all of it in order.
 * </ol>
 */
class LostAcknowledgmentRecoveryTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    private static KafkaProducer<byte[], byte[]> retryingIdempotentProducer(ClusterSession session) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 20_000);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return new KafkaProducer<>(config);
    }

    @Test
    void anIdempotentRetryingProducerRecoversFromALostAcknowledgmentAndTheLogHoldsTheRecordOnce() throws Exception {
        FaultRule loseAcknowledgment = new FaultRule(
                new RuleId("lose-ack"),
                RequestSelector.of(
                        KnownKafkaIds.PRODUCE, "contract-topic", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.DisconnectConnection());

        try (ClusterSession session = GrpcClusterBackend.connect(sidecar.channel()).start(SPEC);
                KafkaTraffic traffic = new KafkaTraffic(sidecar);
                KafkaProducer<byte[], byte[]> producer = retryingIdempotentProducer(session)) {
            session.faults().arm(loseAcknowledgment);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            // The client is never told about the loss: its retry succeeds.
            producer.send(new ProducerRecord<>("contract-topic", 0, null, "once".getBytes()))
                    .get(30, TimeUnit.SECONDS);

            // 1. Applied once, despite the retry.
            assertThat(traffic.recordsInLog(session)).as("the retry of an applied request is deduplicated").isEqualTo(1);

            // 2. The loss, as the backend recorded it.
            ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, java.time.Duration.ofSeconds(10))
                    .orElseThrow(() -> new AssertionError("the acknowledgment loss was not recorded as a fault"));
            assertThat(applied.phase()).isEqualTo(RequestPhase.AFTER_APPLY_BEFORE_RESPONSE);
            assertThat(probe.awaitFirst(
                            ScenarioEvent.ConnectionClosed.class,
                            c -> c.reason() == ConnectionCloseReason.FAULT && c.causedBy().equals(java.util.Optional.of(applied.eventId())),
                            java.time.Duration.ofSeconds(10)))
                    .as("the connection was closed by that fault")
                    .isPresent();

            // 3. The retry was a second Produce, and it was acknowledged.
            ScenarioEvent.ResponseWritten acknowledged = probe.awaitFirst(
                            ScenarioEvent.ResponseWritten.class,
                            w -> probe.events().stream().anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                    && r.requestId().equals(w.requestId())
                                    && r.api().equals(KnownKafkaIds.PRODUCE)),
                            java.time.Duration.ofSeconds(10))
                    .orElseThrow(() -> new AssertionError("the retried Produce was never acknowledged"));
            assertThat(acknowledged.requestId()).as("a different request than the one whose acknowledgment was lost")
                    .isNotEqualTo(applied.requestId());

            // 4. Everything above, read as one complete trace: the lost request has a fault and a close
            // caused by it and no response; the retry is a different request with a response; and what
            // the broker deduplicates on (producer id, epoch and base sequence of the batch) is the
            // same for both, read from the wire. This is the evidence the claim in step 1 rests on,
            // instead of the client library's word for it.
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, java.time.Duration.ofSeconds(10))).isTrue();
            EventTrace trace = EventTrace.snapshot(probe.events());

            RequestView lost = trace.request(applied.requestId()).orElseThrow();
            RequestView retry = trace.request(acknowledged.requestId()).orElseThrow();
            assertThat(lost.neverAnswered()).as("its connection was closed by the fault, so no acknowledgment can follow").contains(true);
            assertThat(lost.faults()).extracting(ScenarioEvent.FaultApplied::eventId).containsExactly(applied.eventId());
            assertThat(lost.closes()).extracting(ScenarioEvent.ConnectionClosed::causedBy)
                    .containsExactly(java.util.Optional.of(applied.eventId()));
            assertThat(retry.answered()).as("the retry was acknowledged").isTrue();
            assertThat(trace.requests(RequestFilter.any().api(KnownKafkaIds.PRODUCE)))
                    .as("the original Produce and its retry")
                    .hasSizeGreaterThanOrEqualTo(2);
            assertThat(trace.undecidable(RequestFilter.any().api(KnownKafkaIds.PRODUCE).producerId(-2)))
                    .as("every Produce reports its identity, so a filter on it is never undecidable")
                    .isEmpty();

            ProducerIdentity lostIdentity = lost.request().producer().orElseThrow();
            ProducerIdentity retryIdentity = retry.request().producer().orElseThrow();
            assertThat(lostIdentity.declared()).as("an idempotent producer declares its identity").isTrue();
            assertThat(retryIdentity.producerId()).as("the retry comes from the same producer").isEqualTo(lostIdentity.producerId());
            assertThat(retryIdentity.producerEpoch()).as("in the same epoch").isEqualTo(lostIdentity.producerEpoch());
            assertThat(retryIdentity.batches()).as("with the same batch, at the same base sequence").isEqualTo(lostIdentity.batches());
            assertThat(trace.requests(RequestFilter.any().producerId(lostIdentity.producerId()).api(KnownKafkaIds.PRODUCE)))
                    .as("both Produce requests are found by the producer id")
                    .extracting(v -> v.request().requestId())
                    .contains(applied.requestId(), acknowledged.requestId());
        }
    }
}
