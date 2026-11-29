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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * How the interposer shuts down, at the boundaries a race would use (ADR-0021). A socket the acceptor took while the interposer
 * was closing is refused rather than registered after the connections were drained, and a teardown that did not finish is an
 * error, never a successful close. The accept/register boundary is held with a barrier instead of being hit by repetition.
 * Nothing here needs Docker.
 */
class InterposerShutdownTest {

    private ScriptedBroker broker;
    private ExecutorService delivery;
    private EventLog log;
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
        interposer = new KafkaInterposer(
                KafkaInterposer.reserve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0)),
                new InetSocketAddress(InetAddress.getLoopbackAddress(), broker.port()), 1, log, new RuleEngine());
    }

    @AfterEach
    void stop() {
        log.close();
        broker.close();
        delivery.shutdownNow();
    }

    @Test
    void aSocketAcceptedWhileTheInterposerIsClosingIsNeverRegisteredAndIsClosed() throws Exception {
        CountDownLatch accepted = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        interposer.afterAccept = () -> {
            accepted.countDown();
            try {
                proceed.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        try (Socket client = new Socket(InetAddress.getLoopbackAddress(), interposer.port())) {
            assertThat(accepted.await(30, TimeUnit.SECONDS)).as("the acceptor took the socket").isTrue();
            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            Thread closer = new Thread(() -> {
                try {
                    interposer.close();
                } catch (RuntimeException e) {
                    closeFailure.set(e);
                }
            }, "test-closer");
            closer.start();
            // close() has set its flag and is waiting for the acceptor, which is held between accept and register
            while (closer.getState() != Thread.State.WAITING && closer.getState() != Thread.State.TIMED_WAITING) {
                Thread.onSpinWait();
            }

            proceed.countDown();
            closer.join(30_000);

            assertThat(closer.isAlive()).isFalse();
            assertThat(closeFailure.get()).as("the teardown was complete").isNull();
            client.setSoTimeout(10_000);
            assertThat(client.getInputStream().read()).as("the socket accepted during the close was closed, not left relaying").isEqualTo(-1);
            assertThat(interposer.acceptedConnections()).as("and was never registered").isEmpty();
        }
    }

    @Test
    void aTeardownThatLeavesARelayThreadRunningIsReportedAsIncompleteNotAsClosed() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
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

        try {
            assertThatThrownBy(() -> interposer.close()).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("did not stop").hasMessageContaining("test-stuck-pump");
        } finally {
            release.countDown();
            stuck.join(10_000);
        }
    }

    @Test
    void aTeardownThatFinishesDoesNotReportAnythingAndClosingAgainIsHarmless() {
        interposer.close();
        interposer.close();
    }
}
