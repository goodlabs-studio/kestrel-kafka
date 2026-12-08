// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Each interleaving of attempt admission and abandonment, placed explicitly on the boundary rather than hoped for. */
class AttemptGateTest {
    @Test void anAttemptAdmittedBeforeAbandonmentIsReportedOutstandingAndIsTheLastOne() {
        var gate = new AttemptGate();
        assertTrue(gate.admit(), "the first attempt is admitted");
        assertTrue(gate.abandon(), "abandonment found an admitted attempt: its effect is unresolved until it settles");
        assertTrue(gate.outstanding());
        gate.finish();
        assertFalse(gate.outstanding(), "the admitted attempt has settled");
        assertFalse(gate.admit(), "no attempt is admitted after abandonment, not even a retry of the one that settled");
    }

    @Test void abandonmentBeforeAnyAdmissionLeavesNothingOutstandingAndNothingEverAdmitted() {
        var gate = new AttemptGate();
        assertFalse(gate.abandon(), "nothing had been admitted");
        assertFalse(gate.outstanding());
        assertFalse(gate.admit(), "the worker that reaches the admission boundary after abandonment is refused");
    }

    @Test void abandonmentBetweenTwoAttemptsRefusesTheSecond() {
        var gate = new AttemptGate();
        assertTrue(gate.admit());
        gate.finish(); // the first attempt met its wake-up and ended; the worker is about to admit a retry
        assertFalse(gate.abandon(), "no attempt is outstanding at this point");
        assertFalse(gate.admit(), "the retry is refused");
    }

    @Test void abandonmentIsIdempotentAndKeepsReportingAnOutstandingAttempt() {
        var gate = new AttemptGate();
        assertTrue(gate.admit());
        assertTrue(gate.abandon());
        assertTrue(gate.abandon(), "a second abandonment still reports the attempt that has not settled");
        gate.finish();
        assertFalse(gate.abandon());
    }
}
