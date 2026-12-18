// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_CANCELLED;
import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_RESUME_GRANTED;
import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_RUN_ENDED;

import org.junit.jupiter.api.Test;

/**
 * C225: why a wait for resume ended is decided from facts, not from which of them a waiter happened to wake up to first. A
 * cancelled run becomes terminal moments after its cancellation is admitted, so both are usually true when the waiter runs.
 */
class ResumeWaitDecisionTest {

    @Test
    void anAdmittedCancellationOutranksTheRunEndWhicheverOfTheTwoTheWaiterWakesToFirst() {
        // cancellation admitted, run already terminal (the waiter slept through both): the cancellation is the reason
        assertThat(HostRuns.resumeWaitDecision(false, true, true)).isEqualTo(RESUME_WAIT_OUTCOME_CANCELLED);
        // cancellation admitted, run not yet terminal
        assertThat(HostRuns.resumeWaitDecision(false, true, false)).isEqualTo(RESUME_WAIT_OUTCOME_CANCELLED);
    }

    @Test
    void aRunThatEndedWithNoCancellationAdmittedIsRunEnded() {
        assertThat(HostRuns.resumeWaitDecision(false, false, true)).isEqualTo(RESUME_WAIT_OUTCOME_RUN_ENDED);
    }

    @Test
    void aGrantIsNeverReportedAsAnythingElseAndNothingEndedMeansKeepWaiting() {
        assertThat(HostRuns.resumeWaitDecision(true, true, true)).isEqualTo(RESUME_WAIT_OUTCOME_RESUME_GRANTED);
        assertThat(HostRuns.resumeWaitDecision(true, false, false)).isEqualTo(RESUME_WAIT_OUTCOME_RESUME_GRANTED);
        assertThat(HostRuns.resumeWaitDecision(false, false, false)).isNull();
    }
}
