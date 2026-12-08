// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Orders the admission of each native attempt of an operation against the operation being abandoned, with one atomic state, so that
 * "abandoned" and "an attempt has begun" can never both be true without the abandoning side knowing it.
 *
 * <p>An attempt is admitted by {@link #admit()} and ended by {@link #finish()}. {@link #abandon()} either wins before any further
 * attempt is admitted (nothing is outstanding and none ever will be) or finds an attempt already admitted. An admitted native call
 * may already be applying its effect and cannot be undone, so the abandoning side is told to wait for it to settle; the attempt
 * that was admitted is the last one.
 */
final class AttemptGate {
    private static final int IDLE = 0;
    private static final int RUNNING = 1;
    private static final int ABANDONED_WHILE_RUNNING = 2;
    private static final int ABANDONED = 3;

    private final AtomicInteger state = new AtomicInteger(IDLE);

    /** Admit one attempt; false when the operation has been abandoned, in which case the attempt must not be made. */
    boolean admit() {
        return state.compareAndSet(IDLE, RUNNING);
    }

    /** End the admitted attempt, whatever its outcome. */
    void finish() {
        if (!state.compareAndSet(RUNNING, IDLE)) state.compareAndSet(ABANDONED_WHILE_RUNNING, ABANDONED);
    }

    /**
     * Abandon the operation: no attempt is admitted from now on.
     *
     * @return true when an attempt had already been admitted and is still outstanding, so its effect is unresolved until it settles;
     *         false when none is, and none will ever be
     */
    boolean abandon() {
        while (true) {
            int seen = state.get();
            switch (seen) {
                case IDLE -> { if (state.compareAndSet(IDLE, ABANDONED)) return false; }
                case RUNNING -> { if (state.compareAndSet(RUNNING, ABANDONED_WHILE_RUNNING)) return true; }
                case ABANDONED_WHILE_RUNNING -> { return true; }
                default -> { return false; }
            }
        }
    }

    /** Whether an admitted attempt is still outstanding. */
    boolean outstanding() {
        int seen = state.get();
        return seen == RUNNING || seen == ABANDONED_WHILE_RUNNING;
    }
}
