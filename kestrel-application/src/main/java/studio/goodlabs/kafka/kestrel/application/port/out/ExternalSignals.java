// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import java.time.Duration;

/**
 * Where a run learns that an external workload has reached a named point (D8-09, D9-19): the source behind
 * {@code Step.AwaitSignal}. A signal is a claim of the caller about its own traffic, never evidence of what the backend
 * did, and it is judged by nothing but the scenario's own assertions on the observed trace.
 */
@FunctionalInterface
public interface ExternalSignals {

    /**
     * Waits at most {@code max} for the signal {@code name}; true once it has been given (and for every later wait: a signal
     * is given once and stays given), false if {@code max} passed first. An interrupt ends the wait.
     */
    boolean await(String name, Duration max) throws InterruptedException;
}
