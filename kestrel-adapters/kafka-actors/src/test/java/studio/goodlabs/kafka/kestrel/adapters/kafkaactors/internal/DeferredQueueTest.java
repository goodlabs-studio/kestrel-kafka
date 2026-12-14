// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** The mechanics of work queued beside a native initialization: held in order, sent when the identity exists, never lost or reordered. */
class DeferredQueueTest {
    @Test void withoutADeferralTheCallerSends() {
        assertThat(new DeferredQueue<String>().offer("a")).isFalse();
    }

    @Test void heldWorkIsSentInSubmissionOrderByTheFlushAloneWithNoLaterAction() throws Exception {
        var q = new DeferredQueue<String>();
        q.begin();
        assertThat(q.offer("a")).isTrue();
        assertThat(q.offer("b")).isTrue();
        assertThat(q.offer("c")).isTrue();
        var sent = new ArrayList<String>();
        q.flush(sent::add);
        assertThat(sent).containsExactly("a", "b", "c");
        assertThat(q.offer("d")).as("the deferral has ended: the caller sends directly").isFalse();
    }

    @Test void workOfferedWhileABatchIsBeingSentJoinsTheNextBatchInOrder() throws Exception {
        var q = new DeferredQueue<String>();
        q.begin();
        q.offer("a");
        q.offer("b");
        var sent = new ArrayList<String>();
        q.flush(item -> {
            sent.add(item);
            if (item.equals("a")) assertThat(q.offer("c")).as("still deferring until the flush finds nothing held").isTrue();
        });
        assertThat(sent).containsExactly("a", "b", "c");
        assertThat(q.offer("d")).isFalse();
    }

    @Test void aProducerThreadOfferingConcurrentlyWithTheFlushLosesAndReordersNothing() throws Exception {
        var q = new DeferredQueue<Integer>();
        q.begin();
        for (int i = 0; i < 100; i++) q.offer(i);
        var sent = java.util.Collections.synchronizedList(new ArrayList<Integer>());
        var started = new CountDownLatch(1);
        var direct = new ArrayList<Integer>(); // offered after the deferral ended: sent by the offering thread itself
        var offering = new Thread(() -> {
            try { started.await(); } catch (InterruptedException e) { return; }
            for (int i = 100; i < 200; i++) if (!q.offer(i)) direct.add(i); // happens-before ordering is established by flush and join
        });
        offering.start();
        q.flush(item -> { sent.add(item); started.countDown(); });
        offering.join(TimeUnit.SECONDS.toMillis(30));
        var all = new ArrayList<>(sent);
        all.addAll(direct);
        // every item is sent exactly once, and the items the flush sent are in submission order
        assertThat(all).containsExactlyInAnyOrderElementsOf(java.util.stream.IntStream.range(0, 200).boxed().toList());
        assertThat(sent).isSorted();
    }

    /** An identity that could not be established ends the deferral and hands back what was never submitted, in order, so the caller can report each as refused (#525, S23). */
    @Test void abandoningTheDeferralHandsBackWhatWasHeldInOrderAndEndsTheDeferral() {
        var queue = new DeferredQueue<String>();
        queue.begin();
        assertThat(queue.offer("a")).isTrue();
        assertThat(queue.offer("b")).isTrue();
        assertThat(queue.abandon()).containsExactly("a", "b");
        assertThat(queue.abandon()).as("nothing is handed back twice").isEmpty();
        assertThat(queue.offer("c")).as("an item offered later is sent directly, there is no identity to wait for").isFalse();
    }
}
