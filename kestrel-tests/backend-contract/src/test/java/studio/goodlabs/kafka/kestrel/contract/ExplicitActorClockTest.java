// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
final class ExplicitActorClockTest {
    @Test void pendingLaunchHoldsClock() throws Exception { ExplicitActorClockCases.pendingLaunchHoldsClock(); }
    @Test void registeredJoins() throws Exception { ExplicitActorClockCases.joinsParticipateInReadiness(); }
    @Test void registeredFutures() throws Exception { ExplicitActorClockCases.futuresParticipateInReadiness(); }
    @Test void unauthorizedActor() throws Exception { ExplicitActorClockCases.unregisteredActorRejected(); }
    @Test void caughtWatchdogIsInfrastructureFailure() throws Exception { ExplicitActorClockCases.caughtWatchdogRemainsInfrastructureFailure(); }
    @Test void nestedWaitHasNewEpoch() throws Exception { ExplicitActorClockCases.nestedWaitChangesReadinessEpoch(); }
    @Test void clockCallbacksAreOwned() throws Exception { ExplicitActorClockCases.scheduledCallbackHasOwnership(); }
    @Test void actorErrorIsRetained() throws Exception { ExplicitActorClockCases.uncaughtActorFailureRetained(); }
    @Test void joinCannotCompleteBeforeLaunch() throws Exception { ExplicitActorClockCases.pendingJoinIsRejected(); }
    @Test void aSurvivorCannotLaunchAfterClosure() throws Exception { ExplicitActorClockCases.sealedScopeRefusesSurvivorLaunch(); }
    @Test void committedParkBeforeNativeBlock() throws Exception { ExplicitActorClockCases.committedParkBeforeNativeBlock(); }
    @Test void observationParkIsCommitted() throws Exception { ExplicitActorClockCases.observationParkIsCommitted(); }
    @Test void elapsedDeadlineDoesNotPark() throws Exception { ExplicitActorClockCases.elapsedDeadlineDoesNotPark(); }
    @Test void interruptionWithdrawsPark() throws Exception { ExplicitActorClockCases.interruptionWithdrawsPark(); }
    @Test void foreignPrimitivesRefused() throws Exception { ExplicitActorClockCases.foreignPrimitivesRefusedBeforeExecution(); }
    @Test void completableFuturePark() throws Exception { ExplicitActorClockCases.completableFuturePark(); }
    @Test void releasedCommittedParkHoldsClock() throws Exception { ExplicitActorClockCases.releasedCommittedParkHoldsClock(); }
    @Test void earlyWakeCreatesNewParkEpoch() throws Exception { ExplicitActorClockCases.earlyWakeCreatesNewParkEpoch(); }
    @Test void notificationBeforeParkIsRetained() throws Exception { ExplicitActorClockCases.notificationBeforeParkIsRetained(); }
    @Test void clockNotificationLifecycle() throws Exception { ExplicitActorClockCases.clockNotificationLifecycle(); }
    @Test void timerNotificationWakesDriver() throws Exception { ExplicitActorClockCases.timerNotificationWakesDriver(); }
    @Test void parkNotificationWakesDriver() throws Exception { ExplicitActorClockCases.parkNotificationWakesDriver(); }
    @Test void generationChangeInvalidatesSnapshot() throws Exception { ExplicitActorClockCases.generationChangeInvalidatesSnapshot(); }
    @Test void staleCommitRejected() throws Exception { ExplicitActorClockCases.staleCommitRejected(); }
    @Test void controlledScenarioLifecycle() throws Exception { ExplicitActorClockCases.controlledScenarioLifecycle(); }
    @Test void controlledGateAndTask() throws Exception { ExplicitActorClockCases.controlledGateAndTask(); }
}
