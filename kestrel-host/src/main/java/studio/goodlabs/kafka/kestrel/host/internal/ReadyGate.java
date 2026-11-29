// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.function.BooleanSupplier;

/**
 * What a stream's sending thread waits on while its transport cannot take another message: it is woken by the transport saying it
 * is ready again ({@link #ready}) or by the call being cancelled ({@link #cancel}), never by looking again after a pause.
 *
 * <p>The readiness check and the wait are made under the same monitor that {@link #ready} and {@link #cancel} take to signal, so a
 * transition that happens between the check and the wait cannot be missed: the signalling thread is held until the waiter has
 * begun to wait.
 */
final class ReadyGate {

    private boolean cancelled;

    /** The transport can take more: wakes the sender. */
    synchronized void ready() {
        notifyAll();
    }

    /** The call was cancelled: wakes the sender, and every later wait returns false. */
    synchronized void cancel() {
        cancelled = true;
        notifyAll();
    }

    synchronized boolean cancelled() {
        return cancelled;
    }

    /** Returns true once {@code transportReady} says so, or false as soon as the call is cancelled, whichever comes first. */
    synchronized boolean awaitReady(BooleanSupplier transportReady) throws InterruptedException {
        while (!cancelled) {
            if (transportReady.getAsBoolean()) {
                return true;
            }
            wait();
        }
        return false;
    }
}
