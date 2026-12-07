// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
final class WorkloadCheckpointTest {
    @Test void malformedCheckpointsAndNonCooperativeDriversAreRefused() { WorkloadCheckpointCases.validation(); }
    @Test void faultAndObservationArmAfterArrivalBeforeResume() throws Exception { WorkloadCheckpointCases.lateArming(); }
    @Test void workloadCannotCompleteBeforeCheckpoint() throws Exception { WorkloadCheckpointCases.prematureCompletion(); }
    @Test void workloadCannotHideOutOfOrderArrival() throws Exception { WorkloadCheckpointCases.wrongArrivalCannotBeHidden(); }
    @Test void missingArrivalEndsAtLogicalDeadline() throws Exception { WorkloadCheckpointCases.missingArrival(); }
    @Test void failedInterventionDoesNotResumeWorkload() throws Exception { WorkloadCheckpointCases.failedInterventionNeverResumes(); }
    @Test void withdrawalPrecedesResume() throws Exception { WorkloadCheckpointCases.withdrawalBeforeResume(); }
    @Test void failedWithdrawalDoesNotResumeWorkload() throws Exception { WorkloadCheckpointCases.failedWithdrawalNeverResumes(); }
    @Test void cancellationDoesNotResumeWorkload() throws Exception { WorkloadCheckpointCases.cancellationNeverResumes(); }
}
