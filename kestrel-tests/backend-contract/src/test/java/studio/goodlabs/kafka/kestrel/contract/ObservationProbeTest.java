// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * The probe waits on the callbacks that change what it is asked about, never on a poll: every wait below is released by
 * the event that makes its condition true, and the generous timeouts are only the watchdog that keeps a broken probe from
 * hanging the build (nothing here depends on how long a wait takes).
 */
class ObservationProbeTest {

    private static final Duration WATCHDOG = Duration.ofSeconds(30);

    private static ScenarioEvent armed(long seq) {
        return new ScenarioEvent.RuleArmed(new EventId("e" + seq), seq, Instant.EPOCH, new RuleId("r"), Optional.empty());
    }

    private static final class Subscription implements Flow.Subscription {
        final AtomicLong requested = new AtomicLong();

        @Override
        public void request(long n) {
            requested.addAndGet(n);
        }

        @Override
        public void cancel() {}
    }

    /** Runs {@code wait} on another thread; the latch says the thread has started, and the wait is released only by a delivery. */
    private static CompletableFuture<Boolean> startWaiting(java.util.function.BooleanSupplier wait, CountDownLatch entered) {
        return CompletableFuture.supplyAsync(() -> {
            entered.countDown();
            return wait.getAsBoolean();
        });
    }

    @Test
    void aWaitForAnEventIsReleasedByItsDelivery() throws Exception {
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE);
        probe.onSubscribe(new Subscription());
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Boolean> arrived = startWaiting(() -> probe.awaitSequence(2, WATCHDOG), entered);
        entered.await();

        probe.onNext(armed(1));
        probe.onNext(armed(2));

        assertThat(arrived.get(WATCHDOG.toSeconds(), TimeUnit.SECONDS)).isTrue();
        assertThat(probe.lastSequence()).isEqualTo(2);
    }

    @Test
    void aWaitForAnEventIsReleasedByAFailureOfTheStreamAndReportsItDidNotArrive() throws Exception {
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE);
        probe.onSubscribe(new Subscription());
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Boolean> arrived = startWaiting(() -> probe.awaitSequence(5, WATCHDOG), entered);
        entered.await();

        probe.onError(new IllegalStateException("lost"));

        assertThat(arrived.get(WATCHDOG.toSeconds(), TimeUnit.SECONDS)).as("ended without the event: not a success").isFalse();
        assertThat(probe.error()).hasValueSatisfying(e -> assertThat(e).hasMessage("lost"));
    }

    @Test
    void aWaitForTheEndIsReleasedByCompletion() throws Exception {
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE);
        probe.onSubscribe(new Subscription());
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Boolean> ended = startWaiting(() -> probe.awaitEnd(WATCHDOG), entered);
        entered.await();

        probe.onComplete();

        assertThat(ended.get(WATCHDOG.toSeconds(), TimeUnit.SECONDS)).isTrue();
        assertThat(probe.completed()).isTrue();
    }

    @Test
    void aWaitForTheSubscriptionIsReleasedByIt() throws Exception {
        ObservationProbe probe = ObservationProbe.unattached(0);
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Boolean> subscribed = startWaiting(() -> probe.awaitSubscribed(WATCHDOG), entered);
        entered.await();

        probe.onSubscribe(new Subscription());

        assertThat(subscribed.get(WATCHDOG.toSeconds(), TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void aConditionOverTheEventsSoFarIsReevaluatedOnEveryDelivery() throws Exception {
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE);
        probe.onSubscribe(new Subscription());
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Boolean> three = startWaiting(() -> probe.awaitMatching(seen -> seen.size() == 3, WATCHDOG), entered);
        entered.await();

        probe.onNext(armed(1));
        probe.onNext(armed(2));
        probe.onNext(armed(3));

        assertThat(three.get(WATCHDOG.toSeconds(), TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void aWaitThatNothingSatisfiesEndsAtItsTimeoutAndSaysSo() {
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE);
        probe.onSubscribe(new Subscription());

        assertThat(probe.awaitSequence(1, Duration.ofMillis(20))).as("nothing arrived: false, never taken for success").isFalse();
        assertThat(probe.awaitEvents(1, Duration.ZERO)).isFalse();
    }

    @Test
    void anInterruptedWaitKeepsTheInterruptAndReportsWhatHolds() throws Exception {
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE);
        probe.onSubscribe(new Subscription());
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<List<Object>> outcome = new CompletableFuture<>();
        Thread waiter = new Thread(() -> {
            entered.countDown();
            boolean result = probe.awaitSequence(9, WATCHDOG);
            outcome.complete(List.of(result, Thread.currentThread().isInterrupted()));
        });
        waiter.start();
        entered.await();

        waiter.interrupt();

        assertThat(outcome.get(WATCHDOG.toSeconds(), TimeUnit.SECONDS)).containsExactly(false, true);
    }

    @Test
    void demandIsTheTestsAndNotTheProbes() {
        ObservationProbe none = ObservationProbe.unattached(0);
        Subscription asked = new Subscription();
        none.onSubscribe(asked);
        assertThat(asked.requested).as("a probe built with no demand has asked for nothing").hasValue(0);
        none.request(3);
        assertThat(asked.requested).hasValue(3);

        ObservationProbe unbounded = ObservationProbe.unattached(Long.MAX_VALUE);
        Subscription all = new Subscription();
        unbounded.onSubscribe(all);
        assertThat(all.requested).hasValue(Long.MAX_VALUE);
    }

    @Test
    void whatWasDeliveredBeforeAWaitBeganSatisfiesItAtOnce() {
        ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE);
        probe.onSubscribe(new Subscription());
        probe.onNext(armed(1));
        probe.onNext(armed(2));

        assertThat(probe.awaitSequence(2, Duration.ofNanos(1))).isTrue();
        assertThat(probe.awaitFirst(ScenarioEvent.RuleArmed.class, Duration.ofNanos(1))).isPresent();
    }
}
