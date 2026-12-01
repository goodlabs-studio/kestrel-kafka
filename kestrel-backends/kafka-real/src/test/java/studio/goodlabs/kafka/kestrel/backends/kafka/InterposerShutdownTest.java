// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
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
 * The interposer's lifecycle, OPEN to CLOSING to DRAINED (ADR-0021), at each boundary a race would use. Every race is held with a
 * barrier at a named checkpoint and released by the test, so what is asserted never depends on how threads happened to be
 * scheduled: a socket accepted while closing, an upstream socket made while closing, a response worker that would start while
 * closing, two closes at once, a teardown that does not finish and is asked again, a hold resolving during a connection close,
 * and a held response whose terminal event must be recorded before the close returns. Nothing here needs Docker.
 */
class InterposerShutdownTest {

    private ScriptedBroker broker;
    private ExecutorService delivery;
    private EventLog log;
    private RuleEngine rules;
    private KafkaInterposer interposer;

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
    }

    @AfterEach
    void stop() {
        log.close();
        broker.close();
        delivery.shutdownNow();
    }

    /** A barrier at one checkpoint: reaching it is signalled, and the thread waits until the test lets it go. */
    private final class Barrier {
        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch go = new CountDownLatch(1);

        Barrier(String point) {
            var previous = interposer.checkpoint;
            interposer.checkpoint = name -> {
                previous.accept(name);
                if (name.equals(point)) {
                    reached.countDown();
                    try {
                        if (!go.await(30, TimeUnit.SECONDS)) {
                            throw new AssertionError("checkpoint not released: " + point);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError("checkpoint interrupted: " + point, e);
                    }
                }
            };
        }

        void awaitReached() throws InterruptedException {
            assertThat(reached.await(30, TimeUnit.SECONDS)).as("the checkpoint was reached").isTrue();
        }
    }

    /** A thread that calls close(), after a barrier if there is one, and keeps what it threw. */
    private final class Closer {
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread thread;

        Closer(String name, CyclicBarrier together) {
            thread = new Thread(() -> {
                try {
                    if (together != null) {
                        together.await(30, TimeUnit.SECONDS);
                    }
                    interposer.close();
                } catch (RuntimeException e) {
                    failure.set(e);
                } catch (Exception e) {
                    failure.set(new AssertionError("the closers did not meet", e));
                }
            }, name);
        }

        Closer started() {
            thread.start();
            return this;
        }

        void awaitBlocked() {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
                assertThat(thread.getState()).as("the closer ended before it blocked").isNotEqualTo(Thread.State.TERMINATED);
                assertThat(System.nanoTime()).as("the closer never blocked").isLessThan(deadline);
                Thread.onSpinWait();
            }
        }

        void awaitDone() throws InterruptedException {
            thread.join(30_000);
            assertThat(thread.isAlive()).as("the close returned").isFalse();
        }
    }

    // ---- accept / close -------------------------------------------------------------------------------------------------

    @Test
    void aSocketAcceptedWhileTheInterposerIsClosingIsNeverRegisteredAndIsClosed() throws Exception {
        Barrier accepted = new Barrier("accepted");
        try (Socket client = new Socket(InetAddress.getLoopbackAddress(), interposer.port())) {
            accepted.awaitReached();
            Closer closer = new Closer("test-closer", null).started();
            closer.awaitBlocked(); // waiting for the acceptor, which is held between accept and admission

            accepted.go.countDown();
            closer.awaitDone();

            assertThat(closer.failure.get()).as("the teardown was complete").isNull();
            assertThat(interposer.isDrained()).isTrue();
            client.setSoTimeout(10_000);
            assertThat(client.getInputStream().read()).as("the socket accepted during the close was closed, not left relaying").isEqualTo(-1);
            assertThat(interposer.acceptedConnections()).as("and was never registered").isEmpty();
            assertThat(interposer.pumpsStarted()).as("and no worker was started for it").isZero();
        }
    }

    // ---- connect / close ------------------------------------------------------------------------------------------------

    @Test
    void aConnectionClosedAfterItMadeItsUpstreamSocketDoesNotConnectItAndKeepsNothing() throws Exception {
        Barrier created = new Barrier("upstream-created");
        try (Socket client = new Socket(InetAddress.getLoopbackAddress(), interposer.port())) {
            created.awaitReached();
            Closer closer = new Closer("test-closer", null).started();
            closer.awaitBlocked(); // the connection was closed, which closed the socket it had published; its worker is held

            created.go.countDown();
            closer.awaitDone();

            assertThat(closer.failure.get()).isNull();
            assertThat(interposer.isDrained()).isTrue();
            assertThat(interposer.pumpsStarted()).as("only the request worker ever started").isEqualTo(1);
            assertThat(interposer.pumps).isEmpty();
            client.setSoTimeout(10_000);
            assertThat(client.getInputStream().read()).as("the client was disconnected").isEqualTo(-1);
        }
    }

    // ---- late worker creation -------------------------------------------------------------------------------------------

    @Test
    void aConnectionClosingWhenItsUpstreamConnectCompletesStartsNoResponseWorkerAndLeavesNothingRunning() throws Exception {
        Barrier connected = new Barrier("upstream-connected");
        try (Socket client = new Socket(InetAddress.getLoopbackAddress(), interposer.port())) {
            connected.awaitReached();
            Closer closer = new Closer("test-closer", null).started();
            closer.awaitBlocked(); // the connections are closed and the close waits for the request worker, held after its connect

            connected.go.countDown();
            closer.awaitDone();

            assertThat(closer.failure.get()).isNull();
            assertThat(interposer.isDrained()).isTrue();
            assertThat(interposer.pumpsStarted()).as("only the request worker was ever started").isEqualTo(1);
            assertThat(interposer.pumps).as("nothing is left running").isEmpty();
            client.setSoTimeout(10_000);
            assertThat(client.getInputStream().read()).as("the client was disconnected").isEqualTo(-1);
        }
    }

    // ---- drain timeout, retry, concurrent close ---------------------------------------------------------------------------

    private Thread stuckWorker(CountDownLatch release) {
        Thread stuck = new Thread(() -> {
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "test-stuck-pump");
        stuck.setDaemon(true);
        stuck.start();
        interposer.pumps.add(stuck);
        interposer.drainBound = Duration.ofMillis(200);
        return stuck;
    }

    @Test
    void aTeardownThatLeavesAWorkerRunningIsAnErrorAndAskingAgainWhileItRunsIsStillAnErrorUntilItEnds() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        Thread stuck = stuckWorker(release);

        try {
            assertThatThrownBy(() -> interposer.close()).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("did not stop").hasMessageContaining("test-stuck-pump");
            assertThat(interposer.isDrained()).isFalse();
            assertThatThrownBy(() -> interposer.close()).as("asked again while the worker still runs: still not closed")
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("test-stuck-pump");
            assertThat(interposer.isDrained()).isFalse();
        } finally {
            release.countDown();
            stuck.join(10_000);
        }

        interposer.close();
        assertThat(interposer.isDrained()).as("closed for real once the worker ended").isTrue();
        interposer.close();
    }

    @Test
    void closesAtTheSameTimeEachReportTheTruthAndNoneSucceedsWhileAWorkerIsStuck() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        Thread stuck = stuckWorker(release);
        try {
            CyclicBarrier together = new CyclicBarrier(2);
            List<Closer> closers = List.of(new Closer("closer-0", together).started(), new Closer("closer-1", together).started());
            for (Closer closer : closers) {
                closer.awaitDone();
                assertThat(closer.failure.get()).as("not closed while the worker runs").isInstanceOf(IllegalStateException.class);
            }
            assertThat(interposer.isDrained()).isFalse();
        } finally {
            release.countDown();
            stuck.join(10_000);
        }

        CyclicBarrier together = new CyclicBarrier(2);
        List<Closer> again = List.of(new Closer("again-0", together).started(), new Closer("again-1", together).started());
        for (Closer closer : again) {
            closer.awaitDone();
            assertThat(closer.failure.get()).as("both close once the worker ended").isNull();
        }
        assertThat(interposer.isDrained()).isTrue();
    }

    // ---- terminal events ------------------------------------------------------------------------------------------------

    /** What a subscriber that replays from the start of the session has received. */
    private static final class Collected implements Flow.Subscriber<ScenarioEvent> {
        private final List<ScenarioEvent> events = new ArrayList<>();
        private final CompletableFuture<Void> completed = new CompletableFuture<>();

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
            completed.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            completed.complete(null);
        }

        List<ScenarioEvent> completedTrace() throws Exception {
            completed.get(30, TimeUnit.SECONDS);
            synchronized (this) {
                return List.copyOf(events);
            }
        }

        synchronized <E extends ScenarioEvent> Optional<E> awaitFirst(Class<E> type, Predicate<E> filter) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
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
    }

    @Test
    void aHoldResolvingDuringSessionCloseUsesThePublishedShutdownCause() throws Exception {
        holdResolvesDuringClose(ConnectionCloseReason.SHUTDOWN, HoldCause.SESSION_CLOSED);
    }

    @Test
    void aHoldResolvingDuringPeerCloseUsesThePublishedPeerCause() throws Exception {
        holdResolvesDuringClose(ConnectionCloseReason.PEER, HoldCause.CONNECTION_LOST);
    }

    /** Force the response worker to resolve after the close wins, but before it discards the hold itself. */
    private void holdResolvesDuringClose(ConnectionCloseReason reason, HoldCause cause) throws Exception {
        RuleId rule = new RuleId("hold");
        rules.arm(new FaultRule(rule,
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));
        Collected events = new Collected();
        log.events(ReplayPosition.startOfSession()).subscribe(events);
        Barrier withheldGate = new Barrier("hold-withheld");
        Barrier closeGate = new Barrier("connection-closing");
        // The raw client has no request timer, retries or other connections that can race with the intended close.
        Closer closer = null;
        ScenarioEvent.ResponseWithheld withheld;
        try (Socket client = new Socket(InetAddress.getLoopbackAddress(), interposer.port())) {
            client.setSoTimeout(30_000);
            client.getOutputStream().write(ProduceFrames.framed(77, 1, (short) 1));
            client.getOutputStream().flush();
            withheldGate.awaitReached();
            withheld = events.awaitFirst(ScenarioEvent.ResponseWithheld.class, w -> w.ruleId().equals(rule)).orElseThrow();
            if (reason == ConnectionCloseReason.SHUTDOWN) {
                closer = new Closer("test-closer", null).started();
            } else {
                client.shutdownOutput(); // explicit EOF, not a producer timeout
            }
            closeGate.awaitReached();
            withheldGate.go.countDown();
            // The close is still paused before touching the hold. Only the response worker can resolve it.
            events.awaitFirst(ScenarioEvent.ResponseReleased.class, r -> r.holdId().equals(withheld.holdId())).orElseThrow();
            closeGate.go.countDown();
            // No response frame may reach the client, even if an event were missing.
            assertThat(KafkaInterposer.readFrame(client.getInputStream())).isNull();
            events.awaitFirst(ScenarioEvent.ConnectionClosed.class, c -> true).orElseThrow();
        } finally {
            withheldGate.go.countDown();
            closeGate.go.countDown();
            if (closer != null) {
                closer.awaitDone();
                assertThat(closer.failure.get()).isNull();
            }
            interposer.close();
        }

        // Drain production workers and the subscriber before asserting absence or uniqueness of events.
        log.close();
        List<ScenarioEvent> trace = events.completedTrace();
        assertThat(trace.stream().filter(ScenarioEvent.ConnectionClosed.class::isInstance)
                .map(ScenarioEvent.ConnectionClosed.class::cast).toList()).singleElement()
                .satisfies(c -> assertThat(c.reason()).isEqualTo(reason));
        assertThat(trace.stream().filter(ScenarioEvent.ResponseReleased.class::isInstance)
                .map(ScenarioEvent.ResponseReleased.class::cast).toList()).singleElement().satisfies(r -> {
                    assertThat(r.holdId()).isEqualTo(withheld.holdId());
                    assertThat(r.requestId()).isEqualTo(withheld.requestId());
                    assertThat(r.causedBy()).contains(withheld.eventId());
                    assertThat(r.state()).isEqualTo(HoldState.DISCARDED);
                    assertThat(r.cause()).isEqualTo(cause);
                });
        assertThat(trace).noneMatch(ScenarioEvent.ResponseWritten.class::isInstance);
        assertThat(interposer.release(rule)).containsExactly(
                new HoldOutcome(withheld.holdId(), withheld.requestId(), HoldState.DISCARDED, cause));
    }

    @Test
    void theCloseDoesNotReturnUntilTheEndOfADiscardedHoldIsRecorded() throws Exception {
        rules.arm(new FaultRule(new RuleId("hold"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));
        Collected events = new Collected();
        log.events(ReplayPosition.startOfSession()).subscribe(events);
        Barrier discarded = new Barrier("hold-discarded");
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:" + interposer.port());
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());

        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            producer.send(new ProducerRecord<>("t", 0, null, new byte[] {1}));
            ScenarioEvent.ResponseWithheld withheld = events.awaitFirst(ScenarioEvent.ResponseWithheld.class, w -> true).orElseThrow();
            Closer closer = new Closer("test-closer", null).started();
            // The hold was discarded by the close, and the worker that waited on it is held before it records the end of the hold.
            discarded.awaitReached();
            closer.awaitBlocked();
            assertThat(closer.thread.isAlive()).as("the close is waiting for that worker, not returning past it").isTrue();

            discarded.go.countDown();
            closer.awaitDone();

            assertThat(closer.failure.get()).isNull();
            ScenarioEvent.ResponseReleased released = events.awaitFirst(ScenarioEvent.ResponseReleased.class,
                    r -> r.requestId().equals(withheld.requestId())).orElseThrow(() -> new AssertionError("the end of the hold was lost"));
            assertThat(released.state()).isEqualTo(HoldState.DISCARDED);
            assertThat(released.cause()).isEqualTo(HoldCause.SESSION_CLOSED);
            producer.close(Duration.ZERO);
        }
    }
}
