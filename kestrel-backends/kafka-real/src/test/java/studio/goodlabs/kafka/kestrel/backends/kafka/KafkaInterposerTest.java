// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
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
 * The interposer against a scripted upstream (RK-01, and the shape of RK-05 without Docker). A real, unmodified Kafka
 * producer talks to the interposer; what the scripted broker does is not a claim about Apache Kafka.
 */
class KafkaInterposerTest {

    private ScriptedBroker broker;
    private ExecutorService delivery;
    private EventLog log;
    private RuleEngine rules;
    private KafkaInterposer interposer;
    private Collected events;

    @BeforeEach
    void start() {
        broker = new ScriptedBroker();
        delivery = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "test-event-delivery");
            thread.setDaemon(true);
            return thread;
        });
        log = new EventLog(Clock.systemUTC(), delivery, EventLog.DEFAULT_RETENTION);
        rules = new RuleEngine();
        interposer = new KafkaInterposer(
                KafkaInterposer.reserve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0)),
                new InetSocketAddress(InetAddress.getLoopbackAddress(), broker.port()), 1, log, rules);
        broker.advertise(interposer.port());
        events = Collected.subscribe(log);
    }

    @AfterEach
    void stop() {
        interposer.close();
        log.close();
        broker.close();
        delivery.shutdownNow();
    }

    private KafkaProducer<byte[], byte[]> producer() {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:" + interposer.port());
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1_500);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 20_000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return new KafkaProducer<>(config);
    }

    private static FaultRule rule(String id, RequestPhase phase, RuleAction action) {
        return new FaultRule(new RuleId(id),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                phase, action);
    }

    @Test
    void anObservedProduceIsRecordedWithItsAcknowledgmentModeProducerIdentityAndConnection() throws Exception {
        try (KafkaProducer<byte[], byte[]> producer = producer()) {
            RecordMetadata metadata = producer.send(new ProducerRecord<>("t", 0, null, "one".getBytes())).get(30, TimeUnit.SECONDS);
            assertThat(metadata.offset()).isZero();
        }

        ScenarioEvent.RequestObserved produce = events.awaitFirst(ScenarioEvent.RequestObserved.class,
                r -> r.api().equals(KnownKafkaIds.PRODUCE)).orElseThrow();
        assertThat(produce.produceAcks()).hasValue(-1);
        assertThat(produce.producer()).isPresent();
        assertThat(produce.producer().get().declared()).as("an idempotent producer declares its identity").isTrue();
        assertThat(produce.connection()).isPresent();
        ScenarioEvent.ResponseWritten written = events.awaitFirst(ScenarioEvent.ResponseWritten.class,
                w -> w.requestId().equals(produce.requestId())).orElseThrow();
        assertThat(written.connection()).isEqualTo(produce.connection());
        assertThat(written.causedBy()).contains(produce.eventId());
        assertThat(interposer.unattributedRequests()).isZero();
    }

    @Test
    void aResponseWithheldAtBeforeSendIsNeverWrittenAndAnIdempotentRetryIsDeduplicated() throws Exception {
        rules.arm(rule("withhold", RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));

        try (KafkaProducer<byte[], byte[]> producer = producer()) {
            RecordMetadata acknowledged = producer.send(new ProducerRecord<>("t", 0, null, "once".getBytes())).get(30, TimeUnit.SECONDS);
            assertThat(acknowledged.offset()).isZero();
        }

        ScenarioEvent.ResponseWithheld withheld = events.awaitFirst(ScenarioEvent.ResponseWithheld.class, w -> true).orElseThrow();
        ScenarioEvent.ResponseReleased released = events.awaitFirst(ScenarioEvent.ResponseReleased.class,
                r -> r.requestId().equals(withheld.requestId())).orElseThrow();
        assertThat(released.state()).as("the client's timeout ended the connection, which discards the hold").isEqualTo(HoldState.DISCARDED);
        assertThat(released.causedBy()).contains(withheld.eventId());
        assertThat(events.all(ScenarioEvent.ResponseWritten.class, w -> w.requestId().equals(withheld.requestId())))
                .as("a withheld response is never written").isEmpty();
        ScenarioEvent.FaultApplied applied = events.awaitFirst(ScenarioEvent.FaultApplied.class, f -> true).orElseThrow();
        assertThat(applied.phase()).isEqualTo(RequestPhase.BEFORE_SEND);
        assertThat(withheld.causedBy()).contains(applied.eventId());

        // The retry is another Produce with the same producer identity, and it was answered.
        List<ScenarioEvent.RequestObserved> produces = events.all(ScenarioEvent.RequestObserved.class,
                r -> r.api().equals(KnownKafkaIds.PRODUCE) && r.producer().isPresent() && r.producer().get().declared());
        assertThat(produces).hasSizeGreaterThanOrEqualTo(2);
        var first = produces.get(0).producer().get();
        var retry = produces.get(1).producer().get();
        assertThat(retry.producerId()).isEqualTo(first.producerId());
        assertThat(retry.producerEpoch()).isEqualTo(first.producerEpoch());
        assertThat(retry.batches()).isEqualTo(first.batches());
        assertThat(events.awaitFirst(ScenarioEvent.ResponseWritten.class, w -> w.requestId().equals(produces.get(1).requestId())))
                .as("the retry was answered").isPresent();

        // Applied once: the scripted broker saw the batch twice and kept it once.
        assertThat(broker.log()).hasSize(1);
    }

    @Test
    void aReleasedResponseIsWrittenAndTheClientIsAcknowledgedWithoutRetrying() throws Exception {
        RuleId id = new RuleId("hold");
        rules.arm(rule("hold", RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));

        try (KafkaProducer<byte[], byte[]> producer = producer()) {
            var future = producer.send(new ProducerRecord<>("t", 0, null, "released".getBytes()));
            ScenarioEvent.ResponseWithheld withheld = events.awaitFirst(ScenarioEvent.ResponseWithheld.class, w -> true).orElseThrow();
            var outcomes = interposer.release(id);
            assertThat(outcomes).hasSize(1);
            assertThat(outcomes.get(0).state()).isEqualTo(HoldState.RELEASED);
            assertThat(future.get(30, TimeUnit.SECONDS).offset()).isZero();
            ScenarioEvent.ResponseWritten written = events.awaitFirst(ScenarioEvent.ResponseWritten.class,
                    w -> w.requestId().equals(withheld.requestId())).orElseThrow();
            assertThat(written.causedBy()).as("a released response is caused by the fault that held it")
                    .isPresent().isNotEqualTo(Optional.of(withheld.eventId()));
        }
        assertThat(broker.log()).hasSize(1);
    }

    @Test
    void aRequestDisconnectedBeforeApplyNeverReachesTheBrokerAndTheRetrySucceeds() throws Exception {
        rules.arm(rule("drop", RequestPhase.BEFORE_APPLY, new RuleAction.DisconnectConnection()));

        try (KafkaProducer<byte[], byte[]> producer = producer()) {
            producer.send(new ProducerRecord<>("t", 0, null, "x".getBytes())).get(30, TimeUnit.SECONDS);
        }

        ScenarioEvent.FaultApplied applied = events.awaitFirst(ScenarioEvent.FaultApplied.class, f -> true).orElseThrow();
        assertThat(applied.phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
        ScenarioEvent.ConnectionClosed closed = events.awaitFirst(ScenarioEvent.ConnectionClosed.class,
                c -> c.reason() == ConnectionCloseReason.FAULT).orElseThrow();
        assertThat(closed.causedBy()).contains(applied.eventId());
        assertThat(closed.requestId()).contains(applied.requestId());
        assertThat(broker.log()).as("the first attempt was never forwarded, so only the retry was applied").hasSize(1);
        assertThat(events.all(ScenarioEvent.ResponseWritten.class, w -> w.requestId().equals(applied.requestId()))).isEmpty();
    }

    @Test
    void closingTheSessionDiscardsAHeldResponseAndNothingIsWritten() throws Exception {
        rules.arm(rule("hold", RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));

        // The producer helper's short request timeout deliberately tests peer loss elsewhere, but must not race this shutdown.
        try (java.net.Socket client = new java.net.Socket(InetAddress.getLoopbackAddress(), interposer.port())) {
            client.setSoTimeout(30_000);
            client.getOutputStream().write(ProduceFrames.framed(77, 1, (short) 1));
            client.getOutputStream().flush();
            ScenarioEvent.ResponseWithheld withheld = events.awaitFirst(ScenarioEvent.ResponseWithheld.class, w -> true).orElseThrow();
            interposer.close();
            ScenarioEvent.ResponseReleased released = events.awaitFirst(ScenarioEvent.ResponseReleased.class,
                    r -> r.requestId().equals(withheld.requestId())).orElseThrow();
            assertThat(released.state()).isEqualTo(HoldState.DISCARDED);
            assertThat(released.cause()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.event.HoldCause.SESSION_CLOSED);
            assertThat(KafkaInterposer.readFrame(client.getInputStream())).isNull();
        }
    }

    @Test
    void eachConnectionHasItsOwnIdentityInEveryEventItCauses() throws Exception {
        try (KafkaProducer<byte[], byte[]> first = producer();
                KafkaProducer<byte[], byte[]> second = producer()) {
            first.send(new ProducerRecord<>("t", 0, null, "a".getBytes())).get(30, TimeUnit.SECONDS);
            second.send(new ProducerRecord<>("t", 0, null, "b".getBytes())).get(30, TimeUnit.SECONDS);
        }
        assertThat(interposer.acceptedConnections()).hasSizeGreaterThanOrEqualTo(2).doesNotHaveDuplicates();
        assertThat(events.all(ScenarioEvent.RequestObserved.class, r -> r.connection().isPresent())
                .stream().map(r -> r.connection().get()).distinct()).hasSizeGreaterThanOrEqualTo(2);
    }

    @Test
    void aFaultOnThePartitionBeyondTheObservationBoundIsAppliedWhileTheObservationIsTruncated() throws Exception {
        // 65 partitions in one request; an event lists the first 64. The rule names the 65th, and a bound on what is observed
        // must never decide what a fault applies to.
        rules.arm(new FaultRule(new RuleId("last"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 64, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT)));

        byte[] answer;
        try (java.net.Socket socket = new java.net.Socket()) {
            socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), interposer.port()), 5_000);
            socket.setSoTimeout(15_000);
            socket.getOutputStream().write(ProduceFrames.framed(77, 65, (short) 1));
            socket.getOutputStream().flush();
            answer = KafkaInterposer.readFrame(socket.getInputStream());
        }

        assertThat(answer).as("the request was answered").isNotNull();
        java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(answer);
        var accessor = new org.apache.kafka.common.protocol.ByteBufferAccessor(buffer);
        var header = new org.apache.kafka.common.message.ResponseHeaderData(
                accessor, org.apache.kafka.common.protocol.ApiKeys.PRODUCE.responseHeaderVersion(ProduceFrames.VERSION));
        assertThat(header.correlationId()).isEqualTo(77);
        var response = new org.apache.kafka.common.message.ProduceResponseData(accessor, ProduceFrames.VERSION);
        assertThat(response.responses().iterator().next().partitionResponses()).hasSize(65)
                .allSatisfy(p -> assertThat(p.errorCode()).as("the fault was applied to the request").isEqualTo((short) 7));

        ScenarioEvent.RequestObserved observed = events.awaitFirst(ScenarioEvent.RequestObserved.class,
                r -> r.api().equals(KnownKafkaIds.PRODUCE)).orElseThrow();
        assertThat(observed.partitions()).as("an event lists only the bound").hasSize(RequestDecoder.EVENT_LIST_BOUND);
        assertThat(observed.partitionsTruncated()).as("and says it was cut").isTrue();
        ScenarioEvent.FaultApplied applied = events.awaitFirst(ScenarioEvent.FaultApplied.class, f -> true).orElseThrow();
        assertThat(applied.requestId()).isEqualTo(observed.requestId());
        assertThat(broker.log()).as("the broker never saw the request").isEmpty();
    }

    @Test
    void aFrameIsReadWhateverTheChunkingOfTheStream() throws Exception {
        byte[] payload = {1, 2, 3, 4, 5};
        byte[] wire = {0, 0, 0, 5, 1, 2, 3, 4, 5, 0, 0, 0, 1, 9};
        InputStream oneByteAtATime = new InputStream() {
            private final ByteArrayInputStream in = new ByteArrayInputStream(wire);

            @Override
            public int read() {
                return in.read();
            }

            @Override
            public int read(byte[] buffer, int offset, int length) {
                return in.read(buffer, offset, Math.min(1, length));
            }
        };

        assertThat(KafkaInterposer.readFrame(oneByteAtATime)).isEqualTo(payload);
        assertThat(KafkaInterposer.readFrame(oneByteAtATime)).isEqualTo(new byte[] {9});
        assertThat(KafkaInterposer.readFrame(oneByteAtATime)).as("a clean end between frames").isNull();
    }

    @Test
    void aTruncatedFrameOrOneLargerThanABrokerAcceptsIsRefusedNeverGuessed() {
        assertThatThrownBy(() -> KafkaInterposer.readFrame(new ByteArrayInputStream(new byte[] {0, 0, 0, 9, 1, 2})))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> KafkaInterposer.readFrame(new ByteArrayInputStream(new byte[] {0x7f, (byte) 0xff, (byte) 0xff, (byte) 0xff})))
                .isInstanceOf(IOException.class);
    }

    @Test
    void aRequestOfAnApiOrVersionThisParserDoesNotKnowIsNotAttributed() {
        // api key 9999, version 0, correlation id 42, no client id.
        byte[] unknownApi = {0x27, 0x0f, 0, 0, 0, 0, 0, 42, (byte) 0xff, (byte) 0xff};
        RequestDecoder.Decoded decoded = RequestDecoder.decode(unknownApi);
        assertThat(decoded.attributed()).isFalse();
        assertThat(decoded.correlationId()).isEqualTo(42);
        // Produce at a version that does not exist (v99).
        byte[] unknownVersion = {0, 0, 0, 99, 0, 0, 0, 7, (byte) 0xff, (byte) 0xff};
        assertThat(RequestDecoder.decode(unknownVersion).attributed()).isFalse();
        assertThatThrownBy(() -> RequestDecoder.decode(new byte[] {0, 0, 0}))
                .as("not even a header").isInstanceOf(IllegalArgumentException.class);
    }

    /** Collects what the log delivers and waits on explicit events, never on elapsed time (real time only bounds a wait). */
    private static final class Collected implements Flow.Subscriber<ScenarioEvent> {
        private static final Duration BOUND = Duration.ofSeconds(30);
        private final List<ScenarioEvent> events = new ArrayList<>();

        static Collected subscribe(EventLog log) {
            Collected collected = new Collected();
            log.events(ReplayPosition.startOfSession()).subscribe(collected);
            return collected;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public synchronized void onNext(ScenarioEvent event) {
            events.add(event);
            notifyAll();
        }

        @Override
        public void onError(Throwable throwable) {}

        @Override
        public void onComplete() {}

        synchronized <E extends ScenarioEvent> List<E> all(Class<E> type, Predicate<E> filter) {
            return events.stream().filter(type::isInstance).map(type::cast).filter(filter).toList();
        }

        synchronized <E extends ScenarioEvent> Optional<E> awaitFirst(Class<E> type, Predicate<E> filter) throws InterruptedException {
            long deadline = System.nanoTime() + BOUND.toNanos();
            while (true) {
                Optional<E> found = all(type, filter).stream().findFirst();
                if (found.isPresent()) {
                    return found;
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return Optional.empty();
                }
                wait(Math.max(1, remaining / 1_000_000));
            }
        }
    }
}
