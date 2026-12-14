// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.ArrayList;
import java.util.List;

/**
 * Work submitted while the identity it needs is still being established. While deferring, {@link #offer} holds an item in submission
 * order and says so; {@link #flush} then sends everything held, in that order, from whichever thread established the identity, and ends
 * the deferral only under the lock that {@code offer} takes, so an item offered while a batch is being sent joins the next batch and
 * nothing is sent out of order or lost. Once the deferral has ended {@code offer} returns false and the caller sends directly.
 */
final class DeferredQueue<T> {
    private final List<T> held = new ArrayList<>();
    private boolean deferring;

    synchronized void begin() { deferring = true; }

    /** True if the item was held for {@link #flush}; false if there is no deferral and the caller sends it. */
    synchronized boolean offer(T item) {
        if (!deferring) return false;
        held.add(item);
        return true;
    }

    /**
     * Ends the deferral without sending: what was still held when the identity could not be established, in submission order. Nothing held here was ever
     * submitted to the client, so the caller reports each as refused, and an item offered afterwards is sent directly (there is no identity to wait for).
     */
    synchronized List<T> abandon() {
        var unsent = List.copyOf(held);
        held.clear();
        deferring = false;
        return unsent;
    }

    /** What sends one held item; it may fail, and a failure stops the flush with the rest still held. */
    interface Sender<T> { void send(T item) throws Exception; }

    void flush(Sender<T> send) throws Exception {
        while (true) {
            List<T> batch;
            synchronized (this) {
                if (held.isEmpty()) { deferring = false; return; }
                batch = List.copyOf(held);
                held.clear();
            }
            for (int i = 0; i < batch.size(); i++) {
                try {
                    send.send(batch.get(i));
                } catch (Exception | Error failure) {
                    // the item whose send failed and every item after it were not sent: they stay held, in order and ahead of anything offered since, for the caller to account for
                    synchronized (this) { held.addAll(0, batch.subList(i, batch.size())); }
                    throw failure;
                }
            }
        }
    }
}
