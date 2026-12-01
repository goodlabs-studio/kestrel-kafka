// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
final class SchedulerProgressTest {
    @Test void orderedPublication() { SchedulerProgressCases.orderedPublication(); }
    @Test void terminalFreeze() { SchedulerProgressCases.terminalFreeze(); }
    @Test void clockPhases() throws Exception { SchedulerProgressCases.sameDeadlineCallbacksBeforeExpiry(); }
    @Test void concurrentPublicationAndFreeze() throws Exception { SchedulerProgressCases.concurrentPublicationAndFreeze(); }
    @Test void rejectedCommitAndCancellation() { SchedulerProgressCases.rejectedCommitAndCancellation(); }
    @Test void exactScenarioDeadline() throws Exception { SchedulerProgressCases.exactScenarioDeadline(); }
    @Test void cleanupFailureCannotBecomeCancellation() { SchedulerProgressCases.cleanupFailureCannotBecomeCancellation(); }
    @Test void typedFaultRestoration() { SchedulerProgressCases.typedFaultRestoration(); }
    @Test void typedParallelOutcome() { SchedulerProgressCases.typedParallelOutcome(); }
    @Test void reverseWitnessOrder() { SchedulerProgressCases.reverseWitnessOrder(); }
    @Test void repeatSnapshotOrder() { SchedulerProgressCases.repeatSnapshotOrder(); }
    @Test void deferredWitnessProgress() { SchedulerProgressCases.deferredWitnessProgress(); }
}
