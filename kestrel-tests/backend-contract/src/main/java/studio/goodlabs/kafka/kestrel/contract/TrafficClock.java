// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.time.Duration;
import java.time.Instant;

/**
 * The clock a backend's test traffic measures on. A real backend's traffic is on the system's: its time passes by itself and
 * {@link #elapse} waits for it. A double that simulates time answers with its own clock and {@link #elapse} moves it, so a test
 * that must let a bound pass (a hold's, a retention's, a transaction's) measures and waits on the clock that produced the bound,
 * and a contract written once runs against both.
 */
public interface TrafficClock {

    /** A monotonic reading on this traffic's clock; only differences mean anything. */
    default long nanoTime() {
        return System.nanoTime();
    }

    /** The wall clock the event timestamps of this traffic's backend are on. */
    default Instant now() {
        return Instant.now();
    }

    /**
     * Ensures {@code duration} of this traffic's time passes before the caller looks for what that time causes (a bound
     * expiring). Time passes by itself on a real backend, whose caller then waits for the event, so this does nothing there; a
     * double that simulates time advances its clock by {@code duration}. It never replaces waiting for the event.
     */
    default void letPass(Duration duration) {}

    /** Lets {@code duration} of this traffic's time pass: real time on a real backend, an advance of the clock on a double. */
    default void elapse(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
