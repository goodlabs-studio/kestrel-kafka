// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
final class RunActorTest {
    @Test void registerBeforeLaunchAndSealBeforeCancel() throws Exception { RunActorCases.batchRegistrationAndSeal(); }
    @Test void nestedCancellationPrecedesRestoration() throws Exception { RunActorCases.nestedCancellationBeforeRestoration(); }
    @Test void swallowedInterruptCannotAdvanceBranch() throws Exception { RunActorCases.swallowedInterruptCannotAdvanceBranch(); }
    @Test void survivingBranchPreventsRestoration() throws Exception { RunActorCases.survivingBranchWithholdsRestoration(); }
    @Test void cancelledRootNeedsNoLogicalTimeToDiagnoseSurvivor() throws Exception { RunActorCases.cancelledRootNeedsNoLogicalTimeToDiagnoseSurvivor(); }
    @Test void survivingWorkloadPreventsRestoration() throws Exception { RunActorCases.survivingWorkloadWithholdsRestoration(); }
    @Test void restorationTimeoutSealsFutureDisarms() throws Exception { RunActorCases.timedOutRestorationCannotStartAnotherDisarm(); }
    @Test void restorationErrorNotLost() { RunActorCases.restorationErrorIsNotAPass(); }
}
