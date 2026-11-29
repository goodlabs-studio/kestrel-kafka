// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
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
 * The whole session, not only its interposer (ADR-0021): when a session is closed while a response is held, the end of that hold is
 * in the trace. The thread that waited on the hold records it after the connection is closed, and the session closes its event log
 * next; without an order between the two, the record could meet a closed log and be lost. Whether it is lost is a race, so the
 * session is closed straight after the hold was recorded, many times. A configuration that would make the interposer connect to
 * itself is refused before anything relays. Nothing here needs Docker.
 */
class SessionCloseTest {

    private static final ClusterSpecification SPEC = new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 9));

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    /** What the event stream delivers, until it completes. */
    private static final class Collected implements Flow.Subscriber<ScenarioEvent> {
        private final List<ScenarioEvent> events = new ArrayList<>();
        private final CountDownLatch completed = new CountDownLatch(1);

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
        public void onError(Throwable throwable) {
            completed.countDown();
        }

        @Override
        public void onComplete() {
            completed.countDown();
        }

        synchronized <E extends ScenarioEvent> Optional<E> awaitFirst(Class<E> type, Predicate<E> filter) throws InterruptedException {
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (true) {
                Optional<E> found = events.stream().filter(type::isInstance).map(type::cast).filter(filter).findFirst();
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

        synchronized List<ScenarioEvent> all() {
            return List.copyOf(events);
        }
    }

    @Test
    void aSessionClosedWhileAResponseIsHeldRecordsTheEndOfTheHoldBeforeItsLogCloses() throws Exception {
        try (ScriptedBroker workload = new ScriptedBroker(); ScriptedBroker witness = new ScriptedBroker()) {
            witness.advertise(witness.port());
            for (int attempt = 0; attempt < 60; attempt++) {
                ClusterBackend backend = new RealKafkaBackendProvider().create(Map.of(
                        "bootstrap", "127.0.0.1:" + workload.port(),
                        "witness-bootstrap", "127.0.0.1:" + witness.port(),
                        "kafka-release", "3.9.0",
                        "interposer-port", String.valueOf(freePort())));
                ClusterSession session = backend.start(SPEC);
                String endpoint = session.bootstrapEndpoints().addresses().get(0);
                // the cluster tells its clients to stay on the interposer, as a real one configured for it does
                workload.advertise(Integer.parseInt(endpoint.substring(endpoint.lastIndexOf(':') + 1)));
                Collected collected = new Collected();
                session.observations().events(ReplayPosition.startOfSession()).subscribe(collected);
                session.faults().arm(new FaultRule(new RuleId("hold"),
                        RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                        RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));

                Properties config = new Properties();
                config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, endpoint);
                config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
                config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config);
                try {
                    producer.send(new ProducerRecord<>("t", 0, null, new byte[] {1}));
                    ScenarioEvent.ResponseWithheld withheld = collected.awaitFirst(ScenarioEvent.ResponseWithheld.class, w -> true)
                            .orElseThrow(() -> new AssertionError("the response was never held"));

                    session.close();

                    assertThat(collected.completed.await(30, TimeUnit.SECONDS)).as("the stream ended with the session").isTrue();
                    assertThat(collected.all()).as("attempt %d: the end of the hold is in the trace", attempt)
                            .anySatisfy(event -> assertThat(event).isInstanceOfSatisfying(ScenarioEvent.ResponseReleased.class, released -> {
                                assertThat(released.requestId()).isEqualTo(withheld.requestId());
                                assertThat(released.state()).isEqualTo(HoldState.DISCARDED);
                                assertThat(released.cause()).isEqualTo(HoldCause.SESSION_CLOSED);
                            }));
                    assertThat(collected.all()).as("and the response was never written")
                            .noneMatch(event -> event instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(withheld.requestId()));
                } finally {
                    producer.close(Duration.ZERO);
                    session.close();
                }
            }
        }
    }
}
