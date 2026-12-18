// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** The identity exchange and the sending of the work queued beside it are held to one budget at every step; the clock is driven by the test. */
class EstablishAndFlushTest {
    private final AtomicLong now = new AtomicLong();
    private final List<String> events = new ArrayList<>();
    private void spend(long millis) { now.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis)); }
    private KafkaActorSession.Deadline budget() { return new KafkaActorSession.Deadline(1_000, now::get); }
    private DeferredQueue<String> held(String... items) {
        var q = new DeferredQueue<String>();
        q.begin();
        for (var item : items) q.offer(item);
        return q;
    }
    private KafkaActorSession.IdentitySteps steps(long initCost, long beginCost) {
        return new KafkaActorSession.IdentitySteps() {
            @Override public void initTransactions() { events.add("init"); spend(initCost); }
            @Override public void beginTransaction() { events.add("begin"); spend(beginCost); }
        };
    }

    @Test void withinTheBudgetTheIdentityIsEstablishedAndTheQueuedWorkIsSentInOrder() throws Exception {
        KafkaActorSession.establishAndFlush(steps(100, 100), held("a", "b"), budget(), item -> { events.add("send " + item); spend(100); });
        assertThat(events).containsExactly("init", "begin", "send a", "send b");
    }

    @Test void aBudgetAlreadySpentSendsNothingAndStartsNoIdentityExchange() {
        var spent = budget();
        spend(1_000);
        assertThatThrownBy(() -> KafkaActorSession.establishAndFlush(steps(0, 0), held("a"), spent, item -> events.add("send " + item)))
                .isInstanceOf(TimeoutException.class);
        assertThat(events).isEmpty();
    }

    @Test void anIdentityExchangeThatReturnsAfterTheBudgetIsAFailureAndNothingFurtherRuns() {
        assertThatThrownBy(() -> KafkaActorSession.establishAndFlush(steps(1_000, 0), held("a"), budget(), item -> events.add("send " + item)))
                .isInstanceOf(TimeoutException.class);
        assertThat(events).as("a late identity is not accepted: no begin and no send").containsExactly("init");
    }

    @Test void aBeginThatSpendsTheBudgetSendsNothing() {
        assertThatThrownBy(() -> KafkaActorSession.establishAndFlush(steps(100, 900), held("a"), budget(), item -> events.add("send " + item)))
                .isInstanceOf(TimeoutException.class);
        assertThat(events).containsExactly("init", "begin");
    }

    @Test void theBudgetBeingSpentWhileSendingStopsTheRemainingWork() {
        assertThatThrownBy(() -> KafkaActorSession.establishAndFlush(steps(100, 100), held("a", "b", "c"), budget(), item -> { events.add("send " + item); spend(900); }))
                .isInstanceOf(TimeoutException.class);
        assertThat(events).as("the first send overran the budget, so the second is never started").containsExactly("init", "begin", "send a");
    }

    @Test void aSingleQueuedSendThatReturnsAfterTheBudgetIsAFailureNotASuccess() {
        // 200 ms of identity work, then the only queued send runs from 200 ms to 1,100 ms against a 1,000 ms budget: nothing is left to start, yet it must not succeed.
        assertThatThrownBy(() -> KafkaActorSession.establishAndFlush(steps(100, 100), held("only"), budget(), item -> { events.add("send " + item); spend(900); }))
                .isInstanceOf(TimeoutException.class);
        assertThat(events).containsExactly("init", "begin", "send only");
    }

    /**
     * Init and begin succeed, then dispatching fails part way (#525, S23): the begin is a success, the first record was sent, the one whose dispatch threw failed and the
     * one after it was never attempted. The flush keeps the failed and the unattempted records held, in order, so none of the accounting is lost.
     */
    @Test void aDispatchFailureAfterASuccessfulInitAndBeginKeepsTheBeginAndAccountsForEveryRecord() throws Exception {
        var established = new java.util.concurrent.atomic.AtomicBoolean();
        var queue = held("A", "B", "C");
        var steps = new KafkaActorSession.IdentitySteps() {
            @Override public void initTransactions() { events.add("init"); }
            @Override public void beginTransaction() { events.add("begin"); established.set(true); }
        };
        var refusal = new org.apache.kafka.common.KafkaException("dispatch refused");
        assertThatThrownBy(() -> KafkaActorSession.establishAndFlush(steps, queue, budget(), item -> {
            if (item.equals("B")) throw refusal;
            events.add("send " + item);
        })).isSameAs(refusal);
        assertThat(events).as("A was sent, B threw, C was never attempted").containsExactly("init", "begin", "send A");
        assertThat(established).as("the begin completed: it is not a failed begin").isTrue();
        var unsent = queue.abandon();
        assertThat(unsent).as("B and C are still held, in order").containsExactly("B", "C");
        assertThat(KafkaActorSession.unsentErrors(established.get(), unsent.size(), refusal))
                .containsExactly("org.apache.kafka.common.KafkaException", "org.apache.kafka.common.KafkaException");
        assertThat(KafkaActorSession.unsentAttempted(established.get(), 0)).as("B's dispatch threw: it was attempted").isTrue();
        assertThat(KafkaActorSession.unsentAttempted(established.get(), 1)).as("C was never attempted").isFalse();
    }

    @Test void aFailedInitOrBeginLeavesEveryQueuedRecordUnattemptedAndTheBeginFailed() {
        var established = new java.util.concurrent.atomic.AtomicBoolean();
        var queue = held("A", "B");
        var refusal = new org.apache.kafka.common.KafkaException("init refused");
        var steps = new KafkaActorSession.IdentitySteps() {
            @Override public void initTransactions() { events.add("init"); throw refusal; }
            @Override public void beginTransaction() { events.add("begin"); established.set(true); }
        };
        assertThatThrownBy(() -> KafkaActorSession.establishAndFlush(steps, queue, budget(), item -> events.add("send " + item))).isSameAs(refusal);
        assertThat(established).isFalse();
        assertThat(events).containsExactly("init");
        var unsent = queue.abandon();
        assertThat(unsent).containsExactly("A", "B");
        assertThat(KafkaActorSession.unsentErrors(established.get(), unsent.size(), refusal))
                .containsExactly("org.apache.kafka.common.KafkaException", "org.apache.kafka.common.KafkaException");
        assertThat(KafkaActorSession.unsentAttempted(established.get(), 0)).as("no record was ever attempted").isFalse();
        assertThat(KafkaActorSession.unsentAttempted(established.get(), 1)).isFalse();
    }
}
